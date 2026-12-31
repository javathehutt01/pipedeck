-- Com que configuração a carga começou a gravar, em resumo. Uma carga que passou por duas configurações pode ter linhas
-- no destino sem a marca dela, e a limpeza no fim apagaria essas linhas.
ALTER TABLE loads ADD COLUMN written_with TEXT;
