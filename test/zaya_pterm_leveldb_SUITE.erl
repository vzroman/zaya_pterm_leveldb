-module(zaya_pterm_leveldb_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(POOL_PARAMS, #{
  pool => #{
    pool_size => 1,
    batch_size => 4
  }
}).

%% Must match ?BYPASS_BATCH_SIZE in zaya_pterm_leveldb.erl
-define(BYPASS_BATCH_SIZE, 100).

-export([
  all/0,
  groups/0,
  init_per_suite/1,
  end_per_suite/1,
  init_per_group/2,
  end_per_group/2,
  init_per_testcase/2,
  end_per_testcase/2
]).

-export([
  default_pool_created_test/1,
  service_api_and_info_test/1,
  low_level_api_test/1,
  write_bypass_threshold_test/1,
  delete_bypass_threshold_test/1,
  iterator_navigation_test/1,
  find_query_variants_test/1,
  fold_and_copy_test/1,
  dump_batch_test/1,
  transaction_api_test/1,
  commit_bypass_threshold_test/1,
  prepare_rollback_roundtrip_test/1,
  is_persistent_test/1,
  concurrent_write_callers_test/1,
  concurrent_mixed_size_callers_test/1
]).

all()->
  [
    default_pool_created_test,
    {group, pool_mode},
    {group, direct_mode}
  ].

groups()->
  Tests = mode_tests(),
  [
    {pool_mode, [sequence], Tests},
    {direct_mode, [sequence], Tests}
  ].

mode_tests()->
  [
    service_api_and_info_test,
    low_level_api_test,
    write_bypass_threshold_test,
    delete_bypass_threshold_test,
    iterator_navigation_test,
    find_query_variants_test,
    fold_and_copy_test,
    dump_batch_test,
    transaction_api_test,
    commit_bypass_threshold_test,
    prepare_rollback_roundtrip_test,
    is_persistent_test,
    concurrent_write_callers_test,
    concurrent_mixed_size_callers_test
  ].

init_per_suite(Config)->
  {ok, _Apps} = application:ensure_all_started(zaya_pterm_leveldb),
  Config.

end_per_suite(_Config)->
  ok = application:stop(zaya_pterm_leveldb),
  ok.

init_per_group(pool_mode, Config)->
  [{mode, pool}, {mode_params, ?POOL_PARAMS} | Config];
init_per_group(direct_mode, Config)->
  [{mode, direct}, {mode_params, #{pool => disabled}} | Config];
init_per_group(_Group, Config)->
  Config.

end_per_group(_Group, _Config)->
  ok.

init_per_testcase(TestCase, Config)->
  Dir =
    filename:join(
      ?config(priv_dir, Config),
      atom_to_list(TestCase) ++ "_" ++ integer_to_list(erlang:unique_integer([positive]))
    ),
  [{db_dir, Dir} | Config].

end_per_testcase(_TestCase, Config)->
  Dir = ?config(db_dir, Config),
  catch zaya_pterm_leveldb:remove(#{dir => Dir}),
  ok.

%%=================================================================
%%  TESTS
%%=================================================================
default_pool_created_test(Config)->
  Params = #{dir => ?config(db_dir, Config)},
  catch zaya_pterm_leveldb:remove(Params),
  Ref = zaya_pterm_leveldb:create(Params),
  try
    ?assert(is_pid(ref_pool(Ref))),
    ok = zaya_pterm_leveldb:write(Ref, [{default_key, default_val}]),
    ?assertEqual([{default_key, default_val}], zaya_pterm_leveldb:read(Ref, [default_key]))
  after
    ok = zaya_pterm_leveldb:close(Ref)
  end.

service_api_and_info_test(Config)->
  Params = backend_params(Config),
  catch zaya_pterm_leveldb:remove(Params),

  Ref1 = zaya_pterm_leveldb:create(Params),
  try
    assert_mode_ref(Config, Ref1),
    ?assertEqual(undefined, zaya_pterm_leveldb:first(Ref1)),
    ?assertEqual(undefined, zaya_pterm_leveldb:last(Ref1)),
    ok = zaya_pterm_leveldb:write(Ref1, [{service_key, service_value}]),
    ?assert(zaya_pterm_leveldb:get_size(Ref1) > 0)
  after
    ok = zaya_pterm_leveldb:close(Ref1)
  end,

  Ref2 = zaya_pterm_leveldb:open(Params),
  try
    assert_mode_ref(Config, Ref2),
    ?assertEqual(
      [{service_key, service_value}],
      zaya_pterm_leveldb:read(Ref2, [service_key])
    )
  after
    ok = zaya_pterm_leveldb:close(Ref2)
  end,

  ?assertEqual(ok, zaya_pterm_leveldb:remove(Params)).

low_level_api_test(Config)->
  with_ref(
    Config,
    fun(Ref)->
      ok = zaya_pterm_leveldb:write(Ref, sample_records()),
      ?assertEqual(
        [{5, five}, {1, one}, {3, three}],
        zaya_pterm_leveldb:read(Ref, [5, 1, 99, 3])
      ),

      ok = zaya_pterm_leveldb:write(Ref, []),
      ok = zaya_pterm_leveldb:delete(Ref, [3, 42]),
      ?assertEqual(
        #{1 => one, 5 => five, 7 => seven},
        read_map(Ref, [1, 5, 7])
      ),

      ok = zaya_pterm_leveldb:delete(Ref, []),
      ?assertEqual([], zaya_pterm_leveldb:read(Ref, [3, 42]))
    end
  ).

write_bypass_threshold_test(Config)->
  Stored = with_ref(
    Config,
    fun(Ref)->
      [
        begin
          KVs = [{{Size, Index}, Index} || Index <- lists:seq(1, Size)],
          ?assertEqual(
            expected_pool_calls(Config, Size),
            pool_calls(fun()-> ok = zaya_pterm_leveldb:write(Ref, KVs) end)
          ),
          ?assertEqual(KVs, zaya_pterm_leveldb:read(Ref, keys(KVs)))
        end
       || Size <- threshold_sizes()
      ],
      zaya_pterm_leveldb:find(Ref, #{})
    end
  ),
  ?assertEqual(lists:sum(threshold_sizes()), length(Stored)),
  ?assertEqual(Stored, persisted(Config)).

delete_bypass_threshold_test(Config)->
  Stored = with_ref(
    Config,
    fun(Ref)->
      [
        begin
          Keys = [{Size, Index} || Index <- lists:seq(1, Size)],
          Kept = [{{Size, kept}, kept}],
          ok = zaya_pterm_leveldb:write(Ref, Kept ++ [{Key, value} || Key <- Keys]),
          ?assertEqual(
            expected_pool_calls(Config, Size),
            pool_calls(fun()-> ok = zaya_pterm_leveldb:delete(Ref, Keys) end)
          ),
          ?assertEqual(Kept, zaya_pterm_leveldb:read(Ref, keys(Kept) ++ Keys))
        end
       || Size <- threshold_sizes()
      ],
      zaya_pterm_leveldb:find(Ref, #{})
    end
  ),
  ?assertEqual(length(threshold_sizes()), length(Stored)),
  ?assertEqual(Stored, persisted(Config)).

iterator_navigation_test(Config)->
  with_ref(
    Config,
    fun(Ref)->
      ?assertEqual(undefined, zaya_pterm_leveldb:first(Ref)),
      ?assertEqual(undefined, zaya_pterm_leveldb:last(Ref)),
      ?assertEqual(undefined, zaya_pterm_leveldb:next(Ref, 1)),
      ?assertEqual(undefined, zaya_pterm_leveldb:prev(Ref, 1)),

      ok = zaya_pterm_leveldb:write(Ref, sample_records()),
      ?assertEqual({1, one}, zaya_pterm_leveldb:first(Ref)),
      ?assertEqual({7, seven}, zaya_pterm_leveldb:last(Ref)),
      ?assertEqual({3, three}, zaya_pterm_leveldb:next(Ref, 1)),
      ?assertEqual({3, three}, zaya_pterm_leveldb:next(Ref, 2)),
      ?assertEqual(undefined, zaya_pterm_leveldb:next(Ref, 7)),
      ?assertEqual({5, five}, zaya_pterm_leveldb:prev(Ref, 7)),
      ?assertEqual({5, five}, zaya_pterm_leveldb:prev(Ref, 6)),
      ?assertEqual(undefined, zaya_pterm_leveldb:prev(Ref, 1))
    end
  ).

find_query_variants_test(Config)->
  MSAtLeastThree = [{{'$1', '$2'}, [{'>=', '$1', 3}], ['$_']}],
  with_ref(
    Config,
    fun(Ref)->
      ok = zaya_pterm_leveldb:write(Ref, sample_records()),

      ?assertEqual(sample_records(), zaya_pterm_leveldb:find(Ref, #{})),
      ?assertEqual(
        [{3, three}, {5, five}, {7, seven}],
        zaya_pterm_leveldb:find(Ref, #{start => 2})
      ),
      ?assertEqual(
        [{1, one}, {3, three}, {5, five}],
        zaya_pterm_leveldb:find(Ref, #{stop => 5})
      ),
      ?assertEqual(
        [{3, three}, {5, five}],
        zaya_pterm_leveldb:find(Ref, #{start => 2, stop => 5})
      ),
      ?assertEqual(
        [{3, three}, {5, five}],
        zaya_pterm_leveldb:find(Ref, #{start => 2, stop => 5, limit => 2})
      ),
      ?assertEqual(
        [{3, three}, {5, five}, {7, seven}],
        zaya_pterm_leveldb:find(Ref, #{ms => MSAtLeastThree})
      ),
      ?assertEqual(
        [{3, three}, {5, five}],
        zaya_pterm_leveldb:find(Ref, #{ms => MSAtLeastThree, limit => 2})
      ),
      ?assertEqual(
        [{3, three}, {5, five}],
        zaya_pterm_leveldb:find(Ref, #{start => 2, stop => 5, ms => MSAtLeastThree})
      ),
      ?assertEqual(
        [{3, three}],
        zaya_pterm_leveldb:find(Ref, #{start => 2, stop => 7, ms => MSAtLeastThree, limit => 1})
      )
    end
  ).

fold_and_copy_test(Config)->
  MSValuesAtLeastThree = [{{'$1', '$2'}, [{'>=', '$1', 3}], ['$2']}],
  with_ref(
    Config,
    fun(Ref)->
      ok = zaya_pterm_leveldb:write(Ref, sample_records()),

      ?assertEqual(
        [seven, five, three],
        zaya_pterm_leveldb:foldl(
          Ref,
          #{ms => MSValuesAtLeastThree},
          fun(Value, Acc)-> [Value | Acc] end,
          []
        )
      ),

      ?assertEqual(
        [1, 3, 5],
        zaya_pterm_leveldb:foldr(
          Ref,
          #{start => 5},
          fun({Key, _Value}, Acc)-> [Key | Acc] end,
          []
        )
      ),

      ?assertEqual(
        [five, three, one],
        zaya_pterm_leveldb:foldl(
          Ref,
          #{stop => 5},
          fun({_K, V}, Acc)-> [V | Acc] end,
          []
        )
      ),

      ?assertEqual(
        [three, five, seven],
        zaya_pterm_leveldb:foldr(
          Ref,
          #{stop => 3},
          fun({_K, V}, Acc)-> [V | Acc] end,
          []
        )
      ),

      ?assertEqual(
        [{5, five}, {3, three}, {1, one}],
        zaya_pterm_leveldb:foldl(
          Ref,
          #{},
          fun({5, five} = Rec, Acc)-> throw({stop, [Rec | Acc]});
             (Rec, Acc)-> [Rec | Acc]
          end,
          []
        )
      ),

      CopyResult = zaya_pterm_leveldb:copy(
        Ref,
        fun(Rec, Acc)-> [Rec | Acc] end,
        []
      ),
      ?assertEqual(
        [{7, seven}, {5, five}, {3, three}, {1, one}],
        CopyResult
      )
    end
  ).

dump_batch_test(Config)->
  with_ref(
    Config,
    fun(Ref)->
      ok = zaya_pterm_leveldb:dump_batch(Ref, [{raw_a, 10}, {raw_b, 20}]),
      ?assertEqual(
        #{raw_a => 10, raw_b => 20},
        read_map(Ref, [raw_a, raw_b])
      )
    end
  ).

transaction_api_test(Config)->
  with_ref(
    Config,
    fun(Ref)->
      ok = zaya_pterm_leveldb:write(Ref, [{keep, 1}, {drop, 2}, {stay, 3}]),

      ok = zaya_pterm_leveldb:commit(Ref, [{keep, 10}, {add, 11}], [drop]),
      ?assertEqual(
        #{keep => 10, add => 11, stay => 3},
        read_map(Ref, [keep, add, stay])
      ),
      ?assertEqual([], zaya_pterm_leveldb:read(Ref, [drop])),

      ok = zaya_pterm_leveldb:commit(Ref, [], [])
    end
  ).

commit_bypass_threshold_test(Config)->
  Limit = ?BYPASS_BATCH_SIZE,
  Half = Limit div 2,
  %% the limit applies to both lists together
  Cases = [
    {Limit, 0}, {0, Limit}, {Half, Limit - Half},
    {Limit, 1}, {1, Limit}, {Limit + 1, 0}, {0, Limit + 1}, {Limit, Limit}
  ],
  Stored = with_ref(
    Config,
    fun(Ref)->
      [
        begin
          Write = [{{Case, write, Index}, new} || Index <- lists:seq(1, WriteSize)],
          Delete = [{Case, delete, Index} || Index <- lists:seq(1, DeleteSize)],
          ok = zaya_pterm_leveldb:write(Ref, [{Key, old} || Key <- Delete]),
          ?assertEqual(
            expected_pool_calls(Config, WriteSize + DeleteSize),
            pool_calls(fun()-> ok = zaya_pterm_leveldb:commit(Ref, Write, Delete) end)
          ),
          ?assertEqual(Write, zaya_pterm_leveldb:read(Ref, keys(Write) ++ Delete))
        end
       || {WriteSize, DeleteSize} = Case <- Cases
      ],

      %% a key in both lists ends up deleted, pooled or not
      [
        begin
          Write = [{{both, Size, Index}, new} || Index <- lists:seq(1, Size)],
          [{Both, new} | Rest] = Write,
          ?assertEqual(
            expected_pool_calls(Config, Size + 1),
            pool_calls(fun()-> ok = zaya_pterm_leveldb:commit(Ref, Write, [Both]) end)
          ),
          ?assertEqual(Rest, zaya_pterm_leveldb:read(Ref, keys(Write)))
        end
       || Size <- [Limit - 1, Limit]
      ],
      zaya_pterm_leveldb:find(Ref, #{})
    end
  ),
  ?assertEqual(Stored, persisted(Config)).

prepare_rollback_roundtrip_test(Config)->
  with_ref(
    Config,
    fun(Ref)->
      ok = zaya_pterm_leveldb:write(Ref, [{item, original}, {drop, old}]),
      {RollbackWrite, RollbackDelete} =
        zaya_pterm_leveldb:prepare_rollback(
          Ref,
          [{item, updated}, {fresh, new}],
          [drop, missing]
        ),
      ok = zaya_pterm_leveldb:commit(Ref, [{item, updated}, {fresh, new}], [drop, missing]),
      ok = zaya_pterm_leveldb:commit(Ref, RollbackWrite, RollbackDelete),
      ?assertEqual(
        #{item => original, drop => old},
        read_map(Ref, [item, drop])
      ),
      ?assertEqual([], zaya_pterm_leveldb:read(Ref, [fresh, missing]))
    end
  ).

is_persistent_test(_Config)->
  ?assertEqual(true, zaya_pterm_leveldb:is_persistent()).

concurrent_write_callers_test(Config)->
  with_ref(
    Config,
    fun(Ref)->
      Parent = self(),
      Keys = lists:seq(1, 8),
      [
        spawn(fun()->
          Parent ! {writer_result, Key, catch zaya_pterm_leveldb:write(Ref, [{Key, Key * 10}])}
        end)
       || Key <- Keys
      ],
      Results = collect_results(length(Keys), []),
      ?assertEqual([], [Result || {_Key, Result} <- Results, Result =/= ok]),
      ?assertEqual(
        maps:from_list([{Key, Key * 10} || Key <- Keys]),
        read_map(Ref, Keys)
      )
    end
  ).

%% Pooled and bypassing writers run side by side, each on its own keys
concurrent_mixed_size_callers_test(Config)->
  Batches = [
    [{{Size, Caller, Index}, Index} || Index <- lists:seq(1, Size)]
   || Size <- [1 | threshold_sizes()],
      Caller <- [1, 2]
  ],
  Stored = with_ref(
    Config,
    fun(Ref)->
      Parent = self(),
      [
        spawn(fun()->
          Parent ! {writer_result, hd(KVs), catch zaya_pterm_leveldb:write(Ref, KVs)}
        end)
       || KVs <- Batches
      ],
      Results = collect_results(length(Batches), []),
      ?assertEqual([], [Result || {_Key, Result} <- Results, Result =/= ok]),
      zaya_pterm_leveldb:find(Ref, #{})
    end
  ),
  ?assertEqual(lists:sort(lists:append(Batches)), Stored),
  ?assertEqual(Stored, persisted(Config)).

%%=================================================================
%%  HELPERS
%%=================================================================
with_ref(Config, Fun)->
  Params = backend_params(Config),
  catch zaya_pterm_leveldb:remove(Params),
  Ref = zaya_pterm_leveldb:create(Params),
  try
    assert_mode_ref(Config, Ref),
    Fun(Ref)
  after
    ok = zaya_pterm_leveldb:close(Ref)
  end.

backend_params(Config)->
  ModeParams = ?config(mode_params, Config),
  Base = #{dir => ?config(db_dir, Config)},
  case ModeParams of
    undefined -> Base;
    _ -> maps:merge(ModeParams, Base)
  end.

assert_mode_ref(Config, Ref)->
  case ?config(mode, Config) of
    pool ->
      ?assert(is_pid(ref_pool(Ref)));
    direct ->
      ?assertEqual(disabled, ref_pool(Ref));
    _ ->
      ok
  end.

ref_pool(Ref)->
  element(tuple_size(Ref), Ref).

sample_records()->
  [{1, one}, {3, three}, {5, five}, {7, seven}].

read_map(Ref, Keys)->
  maps:from_list(zaya_pterm_leveldb:read(Ref, Keys)).

keys(KVs)->
  [Key || {Key, _Value} <- KVs].

threshold_sizes()->
  [
    ?BYPASS_BATCH_SIZE - 1,
    ?BYPASS_BATCH_SIZE,
    ?BYPASS_BATCH_SIZE + 1,
    ?BYPASS_BATCH_SIZE * 5
  ].

%% All records after reopen: the persistent_term copy then holds only what LevelDB has
persisted(Config)->
  Ref = zaya_pterm_leveldb:open(backend_params(Config)),
  try
    zaya_pterm_leveldb:find(Ref, #{})
  after
    ok = zaya_pterm_leveldb:close(Ref)
  end.

%% Pool calls an operation on that many records has to make
expected_pool_calls(Config, Size)->
  case ?config(mode, Config) of
    pool when Size =< ?BYPASS_BATCH_SIZE -> 1;
    _ -> 0
  end.

%% Pool calls the calling process makes while it runs Fun
pool_calls(Fun)->
  Self = self(),
  Tracer = spawn_link(fun()-> count_pool_calls(0) end),
  erlang:trace_pattern({zaya_pool, call, 2}, true, [global]),
  erlang:trace(Self, true, [call, {tracer, Tracer}]),
  try
    Fun()
  after
    erlang:trace(Self, false, [call]),
    erlang:trace_pattern({zaya_pool, call, 2}, false, [global])
  end,
  Delivered = erlang:trace_delivered(Self),
  receive {trace_delivered, Self, Delivered}-> ok end,
  Tracer ! {count, Self},
  receive {pool_calls, Tracer, Count}-> Count end.

count_pool_calls(Count)->
  receive
    {trace, _Pid, call, {zaya_pool, call, _Args}}->
      count_pool_calls(Count + 1);
    {count, From}->
      From ! {pool_calls, self(), Count}
  end.

collect_results(0, Results)->
  Results;
collect_results(Count, Results)->
  receive
    {writer_result, Key, Result}->
      collect_results(Count - 1, [{Key, Result} | Results])
  after
    5000 ->
      ct:fail(timeout)
  end.
