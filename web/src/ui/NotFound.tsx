import { useAccess } from "../lib/api";
import type { AccessRole } from "../lib/api-types";
import { roleNames } from "../lib/roles";
import { Empty, LinkButton } from "./base";

/** Denied diz qual perfil abre o que a pessoa pediu. "Não existe" faria alguém procurar um erro no endereço. */
export function Denied({ role, inside }: { role: AccessRole; inside?: boolean }) {
  const { me } = useAccess();
  return (
    <Empty whole={!inside} pose="search" title={`Esta página pede o perfil ${roleNames[role]}`} actions={!inside && <LinkButton to="/" tone="primary">Ir para a Visão geral</LinkButton>}>
      O seu perfil é {me ? roleNames[me.role] : "outro"}. Uma pessoa com o perfil Admin pode mudar isso em Pessoas e perfis.
    </Empty>
  );
}

export function NotFound() {
  return (
    <Empty whole pose="search" title="Esta página não existe" actions={<LinkButton to="/" tone="primary">Ir para a Visão geral</LinkButton>}>
      O Corti procurou e não achou. O endereço pode estar errado, ou o item foi apagado.
    </Empty>
  );
}
