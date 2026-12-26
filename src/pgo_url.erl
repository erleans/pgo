%% Support for giving the connection information of a pool as a URL.
-module(pgo_url).

-export([expand/1]).

%% Replace `url' in a pool's configuration with the options it stands for.
%% An option that is also set on its own takes precedence over the url's.
-spec expand(map()) -> map().
expand(Config) ->
    case maps:take(url, Config) of
        {Url, Config1} ->
            maps:merge(parse(Url), Config1);
        error ->
            Config
    end.

%% Errors don't include the url because it can have a password in it.
parse(Url) ->
    case uri_string:parse(unicode:characters_to_binary(Url)) of
        URI=#{scheme := Scheme} when Scheme =:= <<"postgres">> ;
                                     Scheme =:= <<"postgresql">> ->
            maps:from_list(host(URI) ++ port(URI) ++ userinfo(URI) ++ database(URI) ++ ssl(URI));
        #{} ->
            error({invalid_url, unsupported_scheme});
        {error, Reason, _} ->
            error({invalid_url, Reason})
    end.

host(#{host := Host}) when Host =/= <<>> ->
    [{host, decode(Host)}];
host(_) ->
    [].

port(#{port := Port}) when is_integer(Port) ->
    [{port, Port}];
port(_) ->
    [].

userinfo(#{userinfo := UserInfo}) when UserInfo =/= <<>> ->
    case binary:split(UserInfo, <<":">>) of
        [User, Password] ->
            [{user, decode(User)}, {password, decode(Password)}];
        [User] ->
            [{user, decode(User)}]
    end;
userinfo(_) ->
    [].

database(#{path := <<"/", Database/binary>>}) when Database =/= <<>> ->
    [{database, decode(Database)}];
database(_) ->
    [].

%% `allow' and `prefer' aren't supported because pgo can't fall back from one
%% to the other. The rest of the query string is ignored.
ssl(#{query := Query}) ->
    case uri_string:dissect_query(Query) of
        Params when is_list(Params) ->
            case lists:keyfind(<<"sslmode">>, 1, Params) of
                false ->
                    [];
                {_, <<"disable">>} ->
                    [{ssl, false}];
                {_, Mode} when Mode =:= <<"require">> ;
                               Mode =:= <<"verify-ca">> ;
                               Mode =:= <<"verify-full">> ->
                    [{ssl, true}];
                {_, _} ->
                    error({invalid_url, unsupported_sslmode})
            end;
        {error, Reason, _} ->
            error({invalid_url, Reason})
    end;
ssl(_) ->
    [].

decode(Value) ->
    try
        binary_to_list(uri_string:percent_decode(Value))
    catch
        throw:{error, _, _} ->
            error({invalid_url, invalid_percent_encoding})
    end.
