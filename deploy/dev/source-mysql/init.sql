-- Origem MySQL: as entregas da loja, prontas para o modo contínuo. O contêiner já sobe com o binlog em ROW.
create table transportadoras (
  id     int auto_increment primary key,
  nome   varchar(80) not null,
  modal  enum('rodoviario', 'aereo', 'fluvial') not null
) character set utf8mb4;

create table entregas (
  id                bigint unsigned auto_increment primary key,
  pedido_id         bigint        not null,
  transportadora_id int           not null,
  cep               char(8)       not null,
  situacao          varchar(20)   not null default 'coletada',
  peso_kg           decimal(8,3)  not null,
  prevista_para     date          not null,
  entregue_em       datetime(6)   null,
  atualizado_em     timestamp(6)  not null default current_timestamp(6) on update current_timestamp(6),
  foreign key (transportadora_id) references transportadoras(id)
) character set utf8mb4;

create user 'pipedeck'@'%' identified by 'pipedeck';
grant select, reload, show databases, replication slave, replication client on *.* to 'pipedeck'@'%';

insert into transportadoras (nome, modal) values
  ('Rodonorte Cargas', 'rodoviario'), ('Expresso Sertão', 'rodoviario'), ('Aérea Planalto', 'aereo'), ('Navegação Rio Negro', 'fluvial');

delimiter //

create procedure semeia(novas int)
begin
  insert into entregas (pedido_id, transportadora_id, cep, situacao, peso_kg, prevista_para, entregue_em, atualizado_em)
  with recursive series(n) as (select 1 union all select n + 1 from series where n < novas)
  select /*+ set_var(cte_max_recursion_depth = 10000000) */
         n, 1 + n % 4, lpad((n * 7919) % 100000000, 8, '0'),
         elt(1 + n % 3, 'coletada', 'em transito', 'entregue'),
         0.250 + (n * 37 % 9000) / 1000,
         date_add('2026-02-05', interval n % 300 day),
         if(n % 3 = 2, date_add('2026-02-04 10:00:00.123456', interval n % 300 day), null),
         date_add('2026-02-03 08:00:00', interval n minute)
  from series;
end //

create procedure gera_movimento(tamanho int)
begin
  declare i int default 0;
  start transaction;
  while i < tamanho do
    insert into entregas (pedido_id, transportadora_id, cep, peso_kg, prevista_para)
    values (floor(1 + rand() * 10000), 1 + floor(rand() * 4), lpad(floor(rand() * 100000000), 8, '0'), 0.1 + round(rand() * 20, 3), current_date + interval 5 day);
    set i = i + 1;
  end while;
  update entregas set situacao = 'entregue', entregue_em = now(6) where situacao <> 'entregue' order by rand() limit tamanho;
  delete from entregas order by rand() limit 1;
  commit;
end //

delimiter ;

call semeia(5000);
