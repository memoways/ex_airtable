defmodule ExAirtable.TableCache do
  @moduledoc """
  A caching server for an `ExAirtable.Table`.

  Given a module name that implements the `Table` behaviour, it will automatically spawn synchronization processes and provide an in-memory data store that stays in sync with the external Airtable table/base.

  ## Examples

      iex> TableCache.retrieve(MyAirtableTable, "rec1234")
      %Airtable.Record{}

      iex> TableCache.list(MyAirtableTable)
      %Airtable.List{records: [%Airtable.Record{}, ...]}
  """

  alias ExAirtable.{Airtable, TableSynchronizer}
  use GenServer
  require Logger

  defstruct table_module: nil, sync_ref: nil, sync_rate: nil, hash: nil, notify: nil

  @typedoc """
  A struct that contains the state for a `TableCache`.
  """
  @type t :: %__MODULE__{
          table_module: module(),
          sync_ref: pid(),
          sync_rate: integer(),
          notify: (() -> any()),
          hash: String.t()
        }

  @cache_secret "exairtable cache secret"

  #
  # PUBLIC API
  #

  @doc """
  Given an `ExAirtable.Table` module and an ID map, delete the record matching that ID.

  This is an asynchronous operation.
  """
  def delete(table_module, %{"id" => id}) do
    GenServer.cast(table_module, {:delete, id})
  end

  @doc """
  Given an `ExAirtable.Table` module, get all `%Airtable.Record{}`s in that cache's table as an `%Airtable.List{}`.
  """
  def list(table_module) do
    values =
      table_module
      |> table_for()
      |> :ets.tab2list()

    {:ok,
     %Airtable.List{
       records:
         Enum.reduce(values, [], fn {id, record}, acc ->
           if id in ["paginated_list", "sync_error"] do
             acc
           else
             [record | acc]
           end
         end)
     }}
  end

  @doc """
  Given an `ExAirtable.Table` module, and a list result, store that result for later cache replacement.

  Once we have the final page in a paginated list (or a list that has less than 100 records), we can replace the cache.

  This function is typically called by an async process to accumulate paginated data from Airtable's list method.
  """
  def push_paginated_list(table_module, %Airtable.List{offset: offset} = list)
      when is_binary(offset) do
    new_list = set_paginated_list(table_module, list)

    fetch_next_page =
      ExAirtable.RateLimiter.Request.create(
        {table_module, :list_async, [[params: [offset: offset]]]},
        {__MODULE__, :push_paginated_list, [table_module]}
      )

    ExAirtable.RateLimiter.request(table_module, fetch_next_page)

    GenServer.cast(table_module, {:set, "paginated_list", new_list})
  end

  def push_paginated_list(table_module, %Airtable.List{offset: offset} = list)
      when is_nil(offset) do
    new_list = set_paginated_list(table_module, list)
    delete(table_module, %{"id" => "paginated_list"})
    set_all(table_module, new_list)
  end

  # A failed or unexpected result must never be treated as an empty table
  # (which would wipe the cache). Drop any partial pagination so the next
  # sync starts from a clean slate.
  def push_paginated_list(table_module, other) do
    Logger.error("ExAirtable sync failed for #{inspect(table_module)}: #{inspect(other)}")

    reason =
      case other do
        {:error, reason} -> reason
        other -> other
      end

    GenServer.cast(table_module, {:sync_error, reason})
  end

  @doc """
  Given an `ExAirtable.Table` module, return the error of the last sync attempt, or `nil` if the last sync succeeded.
  """
  def sync_error(table_module) do
    case retrieve(table_module, "sync_error") do
      {:ok, reason} -> reason
      _ -> nil
    end
  end

  @doc """
  Given an `ExAirtable.Table` module and a string key, get the %Record{} in that cache with the matching key.
  """
  def retrieve(table_module, key) when is_binary(key) do
    table_module
    |> table_for()
    |> :ets.lookup(key)
    |> case do
      [{^key, value} | _] ->
        {:ok, value}

      _ ->
        {:error, :not_found}
    end
  end

  @doc """
  Given an `ExAirtable.Table` module, an ID, and a corresponding item to match that ID, store it in the cache.
  """
  def set(table_module, id, item) when is_binary(id) do
    GenServer.cast(table_module, {:set, id, item})
  end

  @doc """
  Replace an entire cache with a new set of `%ExAirtable.Airtable.Record{}`s.
  """
  def set_all(table_module, %Airtable.List{} = list) do
    GenServer.cast(table_module, {:set_all, list})
  end

  @doc """
  Returns a valid ETS table name for a given `ExAirtable.Table` module.
  """
  def table_for(table_module) do
    (table_module.base().id <> table_module.name())
    |> String.downcase()
    |> String.replace(~r/\W/u, "")
    |> String.to_atom()
  end

  @doc """
  Given an `ExAirtable.Table` module and an `ExAirtable.Airtable.Record{}` struct, update the matching record in the cache, and insert it if it doesn't exist.
  """
  def update(table_module, %Airtable.List{} = list) do
    GenServer.cast(table_module, {:update, list})
  end

  #
  # GENSERVER
  #

  @impl GenServer
  def handle_cast({:delete, id}, %{table_module: table_module} = state) do
    table_module
    |> table_for()
    |> :ets.delete(id)

    notify(state, {:delete, id})

    {:noreply, state}
  end

  def handle_cast({:set, id, item}, %{table_module: table_module} = state) do
    table_module
    |> table_for()
    |> :ets.insert({id, item})

    notify(state, {:update, id, item})

    {:noreply, state}
  end

  def handle_cast(
        {:set_all, %Airtable.List{records: records}},
        %{hash: hash, table_module: table_module} = state
      ) do
    new_hash = generate_hash(records)
    table = table_for(table_module)
    had_error = not is_nil(sync_error(table_module))

    # the sync completed, clear any error from a previous attempt
    :ets.delete(table, "sync_error")

    if hash != new_hash do
      # pull records that have been deleted airtable-side
      with {:ok, %Airtable.List{} = list} <- list(table_module) do
        # :-- is much faster starting with Erlang 23, do not worry about speed here.
        Enum.each(list.records -- records, fn record ->
          :ets.delete(table, record.id)
        end)
      end

      # update/insert new records
      Enum.each(records, &:ets.insert(table, {&1.id, &1}))
    end

    # let listeners clear their error state even if the data didn't change
    if hash != new_hash or had_error do
      notify(state, {:update_all, records})
    end

    {:noreply, %{state | hash: new_hash}}
  end

  def handle_cast({:sync_error, reason}, %{table_module: table_module} = state) do
    table = table_for(table_module)
    :ets.delete(table, "paginated_list")
    :ets.insert(table, {"sync_error", reason})

    notify(state, {:sync_error, reason})

    {:noreply, state}
  end

  def handle_cast({:update, list}, %{table_module: table_module} = state) do
    table = table_for(table_module)

    Enum.each(list.records, fn record ->
      :ets.insert(table, {record.id, record})
      notify(state, {:update, record.id, record})
    end)

    {:noreply, state}
  end

  @impl GenServer
  def handle_info({:DOWN, ref, :process, _object, _reason}, %{sync_ref: ref} = state) do
    {:noreply, %{state | sync_ref: initialize_synchronizer(state)}}
  end

  def handle_info({:EXIT, _, _}, state) do
    {:noreply, state}
  end

  @impl GenServer
  @doc """
  Initialize the caching server.

  This is not meant to be called manually, but will be handle when `start_link/1` is called.

  See `start_link/1` for options.
  """
  def init(opts) do
    table_module = Keyword.fetch!(opts, :table_module)
    :ets.new(table_for(table_module), [:ordered_set, :protected, :named_table])

    state = %__MODULE__{
      notify: Keyword.get(opts, :notify),
      table_module: table_module,
      sync_rate: Keyword.get(opts, :sync_rate, :timer.seconds(30))
    }

    state = %{
      state
      | sync_ref:
          case Keyword.get(opts, :skip_sync) do
            true -> nil
            _ -> initialize_synchronizer(state)
          end
    }

    {:ok, state}
  end

  @doc """
  Start a caching server.

  Valid options (in the `opts` field) include:

  - `table_module` (required) - The module name of the `ExAirtable.Table` module you're caching. If this is not included, the link will raise an error.
  - `sync_rate` - How often (in ms) to refresh data from Airtable.
  - `skip_sync` (boolean) - If you don't want to run the sync server for whatever reason (typically testing)
  """
  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: Keyword.fetch!(opts, :table_module))
  end

  defp initialize_synchronizer(state) do
    {:ok, pid} =
      TableSynchronizer.start_link(
        table_module: state.table_module,
        sync_rate: state.sync_rate
      )

    Process.monitor(pid)
  end

  defp generate_hash(items) do
    :hmac
    |> :crypto.mac(:sha256, @cache_secret, :erlang.term_to_binary(items))
    |> Base.encode64()
  end

  defp set_paginated_list(table_module, list) do
    case retrieve(table_module, "paginated_list") do
      {:ok, existing_list} ->
        %{existing_list | records: List.flatten([existing_list.records | list.records])}

      _ ->
        list
    end
  end

  defp notify(_state, {:delete, "paginated_list"}), do: nil
  defp notify(_state, {:update, "paginated_list", _}), do: nil

  defp notify(%{notify: n, table_module: mod} = _state, data) when is_function(n) do
    n.(mod, data)
  end

  defp notify(_, _), do: nil
end
