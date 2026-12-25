-- Test case for the scenario which ic-proxy peer listener port has been occupied

-- start_matchsubs
-- m/ic_tcp.c:\d+/
-- s/ic_tcp.c:\d+/ic_tcp.c:LINE/
-- end_matchsubs

1:create table PR_16438 (i int);
1:insert into PR_16438 select generate_series(1,100);
1q:

-- get one port and occupy it (start_py_httpserver.sh), then restart cluster
-- start_ignore
!\retcode ic_proxy_port=`psql postgres -Atc "show gp_interconnect_proxy_addresses;" | awk -F ',' '{print $1}' | awk -F ':' '{print $4}'` && gpstop -ai && ./script/start_py_httpserver.sh $ic_proxy_port results/ic_proxy_listen_failed.pid;
!\retcode sleep 2 && gpstart -a;
-- end_ignore

-- execute a query (should fail at once; the timeout only keeps a wrong
-- result from hanging the test)
2:set statement_timeout = '30s';
2:select count(*) from PR_16438;

-- kill the script to release port and execute query again (should successfully);
-- the ic_proxy process retries to listen every second, so wait until a query
-- works instead of for a fixed time
-- start_ignore
!\retcode kill `cat results/ic_proxy_listen_failed.pid` && rm -f results/ic_proxy_listen_failed.pid;
!\retcode for i in `seq 30`; do PGOPTIONS="$PGOPTIONS -c statement_timeout=5s" psql -X -d isolation2test -c 'select count(*) from PR_16438' > /dev/null 2>&1 && break; sleep 1; done;
-- end_ignore
3:set statement_timeout = '30s';
3:select count(*) from PR_16438;
3:drop table PR_16438;
