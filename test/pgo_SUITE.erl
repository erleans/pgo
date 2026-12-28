-module(pgo_SUITE).

-compile(export_all).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

-include("pgo_internal.hrl").

-define(DATABASE, "test").
-define(USER, "test").
-define(PASSWORD, "password").

-define(UNTIL(X), (fun Until(I) when I =:= 20 -> erlang:error(fail);
                       Until(I) -> case X of true -> ok; false -> timer:sleep(10), Until(I+1) end end)(0)).

all() -> [checkout_checkin, checkout_break, recheckout, kill_socket, kill_pid,
          checkout_kill, checkout_disconnect, checkout_query_crash,
          password_as_function, query_timeout, checkout_server_closes,
          checkout_dead_holder, server_closes_idle_connections,
          server_closes_used_connections, ssl_server_closes_idle_connections,
          ssl_server_closes_used_connections].

init_per_suite(Config) ->
    Config.

end_per_suite(_Config) ->
    ok.

init_per_testcase(password_as_function, Config) ->
    Pool = pool_password_as_function,
    application:ensure_all_started(pgo),
    pgo_sup:start_child(Pool, #{pool_size => 1,
                                database => ?DATABASE,
                                user => ?USER,
                                password => fun() -> ?PASSWORD end}),
    Tid = pgo_pool:tid(Pool),
    ?UNTIL((catch ets:info(Tid, size)) =:= 1),
    [{pool_name, Pool} | Config];
init_per_testcase(T, Config) when T =:= checkout_break ;
                                  T =:= checkout_query_crash ;
                                  T =:= recheckout ;
                                  T =:= kill_socket ;
                                  T =:= kill_pid ;
                                  T =:= query_timeout ;
                                  T =:= checkout_server_closes ;
                                  T =:= checkout_dead_holder ->
    Pool = list_to_atom("pool_" ++ atom_to_list(T)),
    application:ensure_all_started(pgo),
    pgo_sup:start_child(Pool, #{pool_size => 1,
                                database => ?DATABASE,
                                user => ?USER,
                                password => ?PASSWORD}),

    Tid = pgo_pool:tid(Pool),
    ?UNTIL((catch ets:info(Tid, size)) =:= 1),

    [{pool_name, Pool} | Config];
init_per_testcase(T, Config) when T =:= ssl_server_closes_idle_connections ;
                                  T =:= ssl_server_closes_used_connections ->
    Pool = list_to_atom("pool_" ++ atom_to_list(T)),
    Server = #{port => 5434,
               ssl => true,
               ssl_options => [{verify, verify_none}]},
    application:ensure_all_started(pgo),
    pgo_sup:start_child(Pool, Server#{pool_size => 10,
                                      database => ?DATABASE,
                                      user => ?USER,
                                      password => ?PASSWORD}),
    Tid = pgo_pool:tid(Pool),
    wait_until(fun() -> (catch ets:info(Tid, size)) =:= 10 end),

    [{pool_name, Pool}, {server, Server} | Config];
init_per_testcase(T, Config) ->
    Pool = list_to_atom("pool_" ++ atom_to_list(T)),
    application:ensure_all_started(pgo),
    pgo_sup:start_child(Pool, #{pool_size => 10,
                                database => ?DATABASE,
                                user => ?USER,
                                password => ?PASSWORD}),
    Tid = pgo_pool:tid(Pool),
    ?UNTIL((catch ets:info(Tid, size)) =:= 10),

    [{pool_name, Pool} | Config].

end_per_testcase(_, _Config) ->
    application:stop(pgo),
    ok.

checkout_checkin(Config) ->
    Name = ?config(pool_name, Config),
    Tid = pgo_pool:tid(Name),

    {ok, Ref, Conn=#conn{}} = pgo:checkout(Name),
    {ok, Ref1, Conn1=#conn{}} = pgo:checkout(Name),

    ?UNTIL((catch ets:info(Tid, size)) =:= 8),

    pgo:checkin(Ref, Conn),
    pgo:checkin(Ref1, Conn1),

    ?UNTIL((catch ets:info(Tid, size)) =:= 10),

    ok.

checkout_break(Config) ->
    Name = ?config(pool_name, Config),
    Tid = pgo_pool:tid(Name),

    {ok, Ref, Conn=#conn{owner=Pid, socket=Socket}} = pgo:checkout(Name),
    pgo_connection:break(Conn, Ref),

    ?UNTIL((catch ets:info(Tid, size)) =:= 1),

    %% verify that the connection we broke is not still in the pool
    %% but the Pid for the pgo_connection proc should be the same
    {ok, _Ref1, #conn{owner=Pid1, socket=Socket1}} = pgo:checkout(Name),
    ?assertNotEqual(Socket, Socket1),
    ?assertEqual(Pid, Pid1),

    ok.

recheckout(Config) ->
    Name = ?config(pool_name, Config),
    Tid = pgo_pool:tid(Name),

    {ok, _, Conn=#conn{socket=Socket}} = pgo:checkout(Name),

    ?UNTIL((catch ets:info(Tid, size)) =:= 0),

    pgo:with_conn(Conn, fun() ->
                                ?assertMatch(#{rows := [{1}]}, pgo:query("select 1", []))
                        end),

    erlang:exit(Socket, kill),
    pgo:with_conn(Conn, fun() ->
                                ?assertEqual({error, closed}, pgo:query("select 1", []))
                        end),

    %% wait for a new connection to be back in the pool
    ?UNTIL((catch ets:info(Tid, size)) =:= 1),
    ?assertMatch(#{rows := [{1}]}, pgo:query("select 1", [], #{pool => Name})),
    {ok, _Ref1={_, _, _, _Holder1}, Conn1} = pgo:checkout(Name),
    pgo:with_conn(Conn1, fun() ->
                                ?assertMatch(#{rows := [{1}]}, pgo:query("select 1", []))
                        end),

    ok.

kill_socket(Config) ->
    Name = ?config(pool_name, Config),
    Tid = pgo_pool:tid(Name),

    {ok, Ref, Conn=#conn{socket=Socket}} = pgo:checkout(Name),

    ?UNTIL((catch ets:info(Tid, size)) =:= 0),

    pgo:with_conn(Conn, fun() ->
                                ?assertMatch(#{rows := [{1}]}, pgo:query("select 1", []))
                        end),

    %% check the conn back in before killing to test what happens if not checked out
    pgo:checkin(Ref, Conn),

    %% socket is killed, a new socket is created and checked in to the pool
    erlang:exit(Socket, kill),

    %% pool should go up to 2 until the next ping that catches the socket is dead
    ?UNTIL((catch ets:info(Tid, size)) =:= 2),

    ok.

kill_pid(Config) ->
    Name = ?config(pool_name, Config),
    Tid = pgo_pool:tid(Name),

    {ok, Ref, Conn=#conn{owner=Pid}} = pgo:checkout(Name),

    ?UNTIL((catch ets:info(Tid, size)) =:= 0),

    pgo:with_conn(Conn, fun() ->
                                ?assertMatch(#{rows := [{1}]}, pgo:query("select 1", []))
                        end),

    %% check the conn back in before killing to test what happens if not checked out
    pgo:checkin(Ref, Conn),
    %% the checkin is handled before the pool answers a later call
    _ = sys:get_state(Name),

    %% socket is killed, a new socket is created and checked in to the pool
    erlang:exit(Pid, kill),

    %% pool should go up to 2 until the old holder is removed
    ?UNTIL((catch ets:info(Tid, size)) =:= 2),

    ok.

checkout_kill(Config) ->
    Name = ?config(pool_name, Config),
    Tid = pgo_pool:tid(Name),

    {ok, _Ref={_, _, _, Holder}, Conn=#conn{socket=Socket}} = pgo:checkout(Name),
    {ok, {_, _, _, _}, Conn1=#conn{owner=Pid1}} = pgo:checkout(Name),

    ?UNTIL((catch ets:info(Tid, size)) =:= 8),

    pgo:with_conn(Conn, fun() ->
                                ?assertMatch(#{rows := [{1}]}, pgo:query("select 1", []))
                        end),

    ?assertMatch([_], ets:tab2list(Holder)),

    %% socket is killed, a new socket is created and checked in to the pool
    erlang:exit(Socket, kill),
    pgo:with_conn(Conn, fun() ->
                                ?assertEqual({error, closed}, pgo:query("select 1", []))
                        end),
    ?assertMatch([_], ets:tab2list(Holder)),

    %% pool goes back to 9
    ?UNTIL((catch ets:info(Tid, size)) =:= 9),

    %% old conn is still closed
    pgo:with_conn(Conn, fun() ->
                                ?assertEqual({error, closed}, pgo:query("select 1", []))
                        end),

    %% second checked out conn works
    pgo:with_conn(Conn1, fun() ->
                                 ?assertMatch(#{rows := [{1}]}, pgo:query("select 1", []))
                         end),

    %% process owning the socket is killed and pool size will then go to 10
    erlang:exit(Pid1, kill),

    %% process was killed, connection now fails
    pgo:with_conn(Conn1, fun() ->
                                 ?assertMatch({error, _}, pgo:query("select 1", []))
                         end),

    ?UNTIL((catch ets:info(Tid, size)) =:= 10),

    ok.

checkout_disconnect(Config) ->
    Name = ?config(pool_name, Config),
    Tid = pgo_pool:tid(Name),

    {ok, Ref, Conn} = pgo:checkout(Name),
    {ok, _Ref1, #conn{owner=Pid1}} = pgo:checkout(Name),

    pgo_pool:disconnect(Ref, some_error, Conn, []),
    ?UNTIL((catch ets:info(Tid, size)) =:= 9),

    erlang:exit(Pid1, kill),
    ?UNTIL((catch ets:info(Tid, size)) =:= 10),

    ok.

password_as_function(Config) ->
    Name = ?config(pool_name, Config),
    ?assertMatch(#{rows := [{1}]}, pgo:query("select 1", [], #{pool => Name})),
    ok.

%% regression test. this would fail with `unexpected message` response to the create query
checkout_query_crash(Config) ->
    Name = ?config(pool_name, Config),
    Tid = pgo_pool:tid(Name),

    {ok, _Ref, Conn} = pgo:checkout(Name),
    pgo:with_conn(Conn, fun() ->
                          pgo:query("select $1::uuid", [<<1,2,3,4,5>>])
                        end),
    pgo:checkin(_Ref, Conn),

    ?UNTIL((catch ets:info(Tid, size)) =:= 1),
    {ok, _Ref1, Conn1} = pgo:checkout(Name),
    pgo:with_conn(Conn1, fun() ->
                           ?assertMatch(#{command := create},
                                        pgo:query("create temporary table foo (_id integer)", []))
                         end),

    ok.

query_timeout(Config) ->
    Name = ?config(pool_name, Config),
    %% Use a very short deadline so the query times out
    Result = pgo:query("SELECT pg_sleep(5)", [],
                       #{pool => Name,
                         pool_options => [{timeout, 500}]}),
    ?assertEqual({error, query_timeout}, Result),
    ok.

%% regression test. the server closes a connection while a client holds it:
%% the connection process exits and a new one registers a holder of its own.
%% the client then checks in the old holder, whose socket is closed. queued
%% again, it would fail every query given it with `closed', for ever.
checkout_server_closes(Config) ->
    Name = ?config(pool_name, Config),
    Tid = pgo_pool:tid(Name),

    {ok, Ref, Conn=#conn{owner=Pid}} = pgo:checkout(Name),
    MRef = erlang:monitor(process, Pid),
    pgo:with_conn(Conn, fun() ->
                                ?assertMatch({error, _},
                                             pgo:query("select pg_terminate_backend(pg_backend_pid())", []))
                        end),
    receive {'DOWN', MRef, process, Pid, _} -> ok after 5000 -> ct:fail(connection_alive) end,

    %% the restarted connection checks its new holder in
    wait_until(fun() -> ets:info(Tid, size) =:= 1 end),

    pgo:checkin(Ref, Conn),
    %% the checkin is handled before the pool answers a later call
    _ = sys:get_state(Name),

    ?assertEqual(1, ets:info(Tid, size)),
    [?assertMatch(#{rows := [{1}]}, pgo:query("select 1", [], #{pool => Name}))
     || _ <- lists:seq(1, 4)],

    ok.

%% regression test. a holder queued in the pool whose connection process has
%% ended belongs to a closed socket. it must be dropped when it comes up for a
%% checkout, not handed to the client, whose query would fail with `closed'.
checkout_dead_holder(Config) ->
    Name = ?config(pool_name, Config),
    Tid = pgo_pool:tid(Name),

    {ok, Ref, Conn=#conn{owner=Pid}} = pgo:checkout(Name),
    pgo:checkin(Ref, Conn),
    %% the checkin is handled before the pool answers a later call
    _ = sys:get_state(Name),

    %% the supervisor starts a new connection, whose holder queues behind the dead one
    erlang:exit(Pid, kill),
    ?UNTIL((catch ets:info(Tid, size)) =:= 2),

    [?assertMatch(#{rows := [{1}]}, pgo:query("select 1", [], #{pool => Name}))
     || _ <- lists:seq(1, 4)],
    _ = sys:get_state(Name),
    ?assertEqual(1, ets:info(Tid, size)),

    ok.

%% regression test. Postgres closes connections that no client holds. the
%% connection processes must hear it, also those that never ran a query, and end,
%% so that the pool only hands out holders of live connections.
server_closes_idle_connections(Config) ->
    server_closes_connections(Config, false).

server_closes_used_connections(Config) ->
    server_closes_connections(Config, true).

%% the same over TLS, where the owner of the socket gets `ssl_closed'
ssl_server_closes_idle_connections(Config) ->
    server_closes_connections(Config, false).

ssl_server_closes_used_connections(Config) ->
    server_closes_connections(Config, true).

server_closes_connections(Config, Used) ->
    Name = ?config(pool_name, Config),
    Tid = pgo_pool:tid(Name),

    Used andalso [?assertMatch(#{rows := [{1}]}, pgo:query("select 1", [], #{pool => Name}))
                  || _ <- lists:seq(1, 20)],
    %% the checkins are handled before the pool answers a later call
    _ = sys:get_state(Name),
    Old = pool_owners(Tid),
    ?assertEqual(10, length(Old)),
    MRefs = [erlang:monitor(process, Pid) || Pid <- Old],

    terminate_other_backends(proplists:get_value(server, Config, #{})),
    [receive {'DOWN', MRef, process, _, _} -> ok
     after 3000 -> ct:fail(connection_did_not_end) end || MRef <- MRefs],

    %% the supervisor starts a new connection for each one that ended
    wait_until(fun() ->
                       New = [Pid || Pid <- pool_owners(Tid), erlang:is_process_alive(Pid)],
                       length(New) =:= 10 andalso New -- Old =:= New
               end),

    Results = [pgo:query("select 1", [], #{pool => Name}) || _ <- lists:seq(1, 20)],
    ?assertEqual([], [Result || Result <- Results, not is_map(Result)]),

    ok.

%% the connection processes that own the queued holders of the pool
pool_owners(Tid) ->
    [ets:lookup_element(Holder, '__info__', 2) || {{_Time, Holder}} <- ets:tab2list(Tid)].

%% ends every connection to the database but its own, as an operator or a restart does
terminate_other_backends(Server) ->
    Admin = pool_admin,
    {ok, _} = pgo_sup:start_child(Admin, Server#{pool_size => 1,
                                                 database => ?DATABASE,
                                                 user => ?USER,
                                                 password => ?PASSWORD}),
    #{rows := Rows} = pgo:query("select pg_terminate_backend(pid) from pg_stat_activity "
                                "where datname = current_database() and pid <> pg_backend_pid()",
                                [], #{pool => Admin}),
    ?assertMatch([_ | _], Rows),
    ok.

wait_until(Fun) ->
    wait_until(Fun, 100).

wait_until(_Fun, 0) ->
    ct:fail(timeout);
wait_until(Fun, N) ->
    case Fun() of
        true -> ok;
        false -> timer:sleep(50), wait_until(Fun, N - 1)
    end.
