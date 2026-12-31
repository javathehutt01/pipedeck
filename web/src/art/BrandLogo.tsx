import { useCatalog } from "../lib/api";
import { brands } from "./brands";
import { Icon } from "./Icon";

const aliases: Record<string, string> = { cloudsql_postgres: "cloudsql", cloudsql_mysql: "cloudsql", azure_blob: "azureblob" };

/** BrandLogo mostra o logotipo do sistema em um azulejo branco, que serve às cores das marcas nos dois temas. */
export function BrandLogo({ kind, size = 32 }: { kind: string; size?: number }) {
  const brand = brands[aliases[kind] ?? kind];
  return (
    <span className="logo" data-size={size >= 40 ? "large" : size <= 24 ? "small" : "medium"} aria-hidden="true">
      {brand ? (
        <svg viewBox="0 0 24 24" width={Math.round(size * 0.6)} height={Math.round(size * 0.6)} fill={brand.color}>
          <path d={brand.path} />
        </svg>
      ) : (
        <Icon name="database" size={Math.round(size * 0.6)} />
      )}
    </span>
  );
}

/** useDriver acha o tipo de um conector no catálogo. Sem catálogo, o nome técnico ainda diz algo. */
export function useDriver(kind: string) {
  const driver = useCatalog().data?.drivers.find((d) => d.kind === kind);
  return { driver, label: driver?.label ?? kind };
}
