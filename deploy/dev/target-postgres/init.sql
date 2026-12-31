-- Destino: o banco de análises. Ele começa vazio, e o Pipedeck cria as tabelas.
create role pipedeck with login password 'pipedeck';
grant usage, create on schema public to pipedeck;
