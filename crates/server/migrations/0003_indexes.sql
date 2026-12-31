-- A auditoria também tem retenção. Sem este índice, cada limpeza leria a tabela inteira.
CREATE INDEX audit_time ON audit(at);
-- Os reenvios pedidos são poucos e somem logo. Cada worker procura por eles a cada segundo.
CREATE INDEX dead_letters_resending ON dead_letters(pipeline_id) WHERE state = 'resending';
