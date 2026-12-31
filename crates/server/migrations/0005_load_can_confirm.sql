-- A limpeza desta carga não rodou, e a confirmação de uma pessoa resolve. Uma carga antiga não diz, e conta como não.
ALTER TABLE loads ADD COLUMN can_confirm BIGINT NOT NULL DEFAULT 0;
