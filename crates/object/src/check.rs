//! O teste de conexão: listar, ler, gravar com condição e apagar, com um arquivo nosso.

use futures::StreamExt;
use object_store::{
    Error as StoreError, GetOptions, GetRange, ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion,
    path::Path,
};
use pipedeck_core::{
    Error, ErrorKind, Result,
    driver::CheckScope,
    model::{Check, Role},
};

use crate::{
    conn::Store,
    folder::{Folder, list_up_to},
    problem::explain,
};

const LIST: &str = "Acesso ao bucket";
const READ: &str = "Leitura das pastas";
const WRITE: &str = "Gravação";
const CONDITION: &str = "Gravação com condição";
const BACK: &str = "Leitura do que foi gravado";
const DELETE: &str = "Exclusão";

pub async fn run(store: Result<Store>, role: Role, scope: &CheckScope) -> Vec<Check> {
    let names: &[&str] = match role {
        Role::Source => &[LIST, READ],
        Role::Destination => &[LIST, WRITE, CONDITION, BACK, DELETE],
    };
    let mut checks = Vec::new();
    let done = async {
        let store = store?;
        first_name(&store).await?;
        checks.push(Check::ok(LIST, "O Pipedeck pode listar os arquivos."));
        match role {
            Role::Source => checks.push(read(&store, scope).await?),
            Role::Destination => write(&store, &mut checks).await?,
        }
        Ok::<_, Error>(())
    };
    let done = done.await;
    let mut missing = names.iter().filter(|n| !checks.iter().any(|c| c.name == **n)).copied().collect::<Vec<_>>();
    if let Err(e) = done
        && !missing.is_empty()
    {
        let fix = e.fix.clone().unwrap_or_else(|| "Tente de novo.".into());
        checks.push(Check::failed(missing.remove(0), e.message, fix));
    }
    checks.extend(missing.into_iter().map(Check::skipped));
    checks
}

async fn first_name(store: &Store) -> Result<()> {
    let mut stream = store.inner.list(store.root());
    store.ask("listar os arquivos", async { stream.next().await.transpose() }).await.map(|_| ())
}

async fn read(store: &Store, scope: &CheckScope) -> Result<Check> {
    if scope.objects.is_empty() {
        return Ok(Check::ok(READ, "A leitura de cada pasta é conferida quando você escolhe as pastas."));
    }
    let mut files = 0;
    for name in &scope.objects {
        let listing = list_up_to(store, name, &Folder::default(), 1).await?;
        let Some(file) = listing.files.first() else {
            return Ok(Check::failed(
                READ,
                format!("A pasta {name} está vazia ou não existe."),
                "Confira o nome da pasta. Nomes que começam com _ ou . não são lidos.",
            ));
        };
        files += listing.total;
        let options = GetOptions { range: Some(GetRange::Bounded(0..1)), ..GetOptions::default() };
        let get = async { store.inner.get_opts(&file.path, options).await?.bytes().await };
        store.ask(&format!("ler um arquivo da pasta {name}"), get).await?;
    }
    Ok(Check::ok(READ, format!("O Pipedeck pode ler {files} arquivo(s).")))
}

/// Confere as duas condições que a saída usa: criar só o que não existe, e trocar só a versão esperada. Um serviço pode
/// respeitar uma e ignorar a outra, e então dois workers confirmariam ao mesmo tempo.
async fn conditions(store: &Store, path: &Path, text: &'static [u8]) -> Result<bool> {
    const WHAT: &str = "gravar com condição";
    let refused = |done: object_store::Result<_>| match done {
        Err(StoreError::AlreadyExists { .. } | StoreError::Precondition { .. }) => Ok(true),
        Err(e) => Err(explain(&e, WHAT)),
        Ok(_) => Ok(false),
    };
    let put = |mode: PutMode, text: &'static [u8]| {
        store.inner.put_opts(path, PutPayload::from_static(text), PutOptions::from(mode))
    };
    if !refused(put(PutMode::Create, text).await)? {
        return Ok(false);
    }
    let meta = store.ask(WHAT, store.inner.head(path)).await?;
    let version = UpdateVersion { e_tag: meta.e_tag, version: meta.version };
    store.ask(WHAT, put(PutMode::Update(version.clone()), b"Outra versao.\n")).await?;
    let held = refused(put(PutMode::Update(version), text).await)?;
    // A leitura de volta espera o texto do começo.
    store.ask(WHAT, put(PutMode::Overwrite, text)).await?;
    Ok(held)
}

async fn write(store: &Store, checks: &mut Vec<Check>) -> Result<()> {
    const TEXT: &[u8] = b"Teste de conexao do Pipedeck. Pode apagar.\n";
    let now = chrono::Utc::now().timestamp_micros();
    let path = store.at(&format!("_pipedeck/teste-{now}.txt"))?.ok_or_else(|| Error::internal("teste sem nome"))?;
    let create = || store.inner.put_opts(&path, PutPayload::from_static(TEXT), PutOptions::from(PutMode::Create));
    store.ask("gravar um arquivo de teste", create()).await?;
    checks.push(Check::ok(WRITE, "O Pipedeck pode gravar arquivos."));
    match conditions(store, &path, TEXT).await {
        Ok(true) => {
            checks.push(Check::ok(CONDITION, "O serviço recusa gravar por cima quando a versão não é a esperada."));
        }
        Err(e) => {
            _ = store.inner.delete(&path).await;
            return Err(e);
        }
        Ok(false) => checks.push(Check::failed(
            CONDITION,
            "O serviço aceitou gravar por cima de um arquivo sem conferir a versão dele.",
            "Atualize o serviço. O Pipedeck usa a gravação condicional para deixar um só worker gravar.",
        )),
    }
    let back = store.ask("ler o arquivo de teste", async { store.inner.get(&path).await?.bytes().await }).await?;
    if back != TEXT {
        return Err(Error::new(ErrorKind::Data, "O arquivo de teste voltou diferente do que foi gravado."));
    }
    checks.push(Check::ok(BACK, "O arquivo voltou igual."));
    store.ask("apagar o arquivo de teste", store.inner.delete(&path)).await?;
    checks.push(Check::ok(DELETE, "O Pipedeck pode apagar os arquivos que gravou."));
    Ok(())
}
