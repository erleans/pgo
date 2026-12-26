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
          url, url_options, url_invalid].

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
init_per_testcase(url, Config) ->
    Pool = pool_url,
    application:ensure_all_started(pgo),
    pgo_sup:start_child(Pool, #{pool_size => 1,
                                url => "postgres://" ?USER ":" ?PASSWORD "@127.0.0.1:5432/" ?DATABASE}),
    Tid = pgo_pool:tid(Pool),
    ?UNTIL((catch ets:info(Tid, size)) =:= 1),
    [{pool_name, Pool} | Config];
init_per_testcase(T, Config) when T =:= url_options ;
                                  T =:= url_invalid ->
    Config;
init_per_testcase(T, Config) when T =:= checkout_break ;
                                  T =:= checkout_query_crash ;
                                  T =:= recheckout ;
                                  T =:= kill_socket ;
                                  T =:= kill_pid ;
                                  T =:= query_timeout ;
                                  T =:= checkout_server_closes ->
    Pool = list_to_atom("pool_" ++ atom_to_list(T)),
    application:ensure_all_started(pgo),
    pgo_sup:start_child(Pool, #{pool_size => 1,
                                database => ?DATABASE,
                                user => ?USER,
                                password => ?PASSWORD}),

    Tid = pgo_pool:tid(Pool),
    ?UNTIL((catch ets:info(Tid, size)) =:= 1),

    [{pool_name, Pool} | Config];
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

url(Config) ->
    Name = ?config(pool_name, Config),
    ?assertMatch(#{rows := [{<<?USER>>, <<?DATABASE>>}]},
                 pgo:query("select current_user::text, current_database()::text", [], #{pool => Name})),

    {ok, Pid} = pgo_notifications:start_link(#{url => <<"postgresql://" ?USER ":" ?PASSWORD "@127.0.0.1/" ?DATABASE>>}),
    ?assertMatch({ok, _}, pgo_notifications:listen(Pid, <<"url_chan">>)),
    gen_statem:stop(Pid),
    ok.

url_options(_Config) ->
    ?assertEqual(#{host => "db.example.com", port => 5433, user => "me",
                   password => "secret", database => "mydb"},
                 pgo_url:expand(#{url => "postgres://me:secret@db.example.com:5433/mydb"})),

    %% what isn't in the url is left to the defaults
    ?assertEqual(#{host => "localhost"}, pgo_url:expand(#{url => "postgresql://localhost"})),
    ?assertEqual(#{host => "localhost", user => "me", database => "mydb"},
                 pgo_url:expand(#{url => <<"postgres://me@localhost/mydb">>})),

    %% percent-encoded parts, including a unix socket directory as the host
    ?assertEqual(#{host => "/tmp/postgresql", user => "m@e", password => "s:/?#t", database => "my db"},
                 pgo_url:expand(#{url => "postgres://m%40e:s%3A%2F%3F%23t@%2Ftmp%2Fpostgresql/my%20db"})),

    %% options set on their own take precedence and the rest are kept
    ?assertEqual(#{host => "localhost", user => "me", password => "other", database => "mydb", pool_size => 5},
                 pgo_url:expand(#{url => "postgres://me:secret@localhost/mydb", password => "other", pool_size => 5})),

    [?assertEqual(#{host => "localhost", database => "mydb", ssl => SSL},
                  pgo_url:expand(#{url => "postgres://localhost/mydb?application_name=a&sslmode=" ++ Mode}))
     || {Mode, SSL} <- [{"disable", false}, {"require", true}, {"verify-ca", true}, {"verify-full", true}]],

    ?assertEqual(#{host => "localhost"}, pgo_url:expand(#{host => "localhost"})),
    ok.

url_invalid(_Config) ->
    ?assertError({invalid_url, unsupported_scheme}, pgo_url:expand(#{url => "mysql://localhost/mydb"})),
    ?assertError({invalid_url, unsupported_scheme}, pgo_url:expand(#{url => "localhost"})),
    ?assertError({invalid_url, unsupported_sslmode}, pgo_url:expand(#{url => "postgres://localhost/mydb?sslmode=prefer"})),
    ?assertError({invalid_url, invalid_percent_encoding}, pgo_url:expand(#{url => "postgres://me:%zz@localhost/mydb"})),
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

wait_until(Fun) ->
    wait_until(Fun, 100).

wait_until(_Fun, 0) ->
    ct:fail(timeout);
wait_until(Fun, N) ->
    case Fun() of
        true -> ok;
        false -> timer:sleep(50), wait_until(Fun, N - 1)
    end.
