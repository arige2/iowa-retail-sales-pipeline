select format('create role ai_reader login password %L', :'pw')
where not exists (select 1 from pg_roles where rolname = 'ai_reader')
\gexec
alter role ai_reader password :'pw';
alter role ai_reader set default_transaction_read_only = on;
alter role ai_reader set statement_timeout = '15s';
grant connect on database iowa_retail to ai_reader;
revoke all on schema public from ai_reader;
grant usage on schema marts to ai_reader;
grant select on all tables in schema marts to ai_reader;
alter default privileges for role retail in schema marts grant select on tables to ai_reader;
