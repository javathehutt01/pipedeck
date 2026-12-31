-- De quem é o token. O nome em `created_by` muda e se repete, e por ele não dá para saber o que cai com um bloqueio.
-- Nulo: a conta foi apagada e o token ficou, ou o dono de um token antigo não se sabe. Esse token só cai na tela de
-- tokens.
ALTER TABLE tokens ADD COLUMN user_id TEXT REFERENCES users(id) ON DELETE SET NULL;
CREATE INDEX tokens_user ON tokens(user_id);

-- Só uma pessoa cria tokens, e a auditoria guardou o usuário dela. Uma conta mais nova que o registro é de outra pessoa,
-- que ficou com o usuário de alguém que saiu.
UPDATE tokens SET user_id = (
  SELECT u.id FROM audit a JOIN users u ON u.login = a.actor AND u.created_at <= a.at
  WHERE a.action = 'token.create' AND a.target_id = tokens.id AND a.token IS NULL
);
