//! Escreve em TypeScript os tipos que a API e a tela dividem. A tela nunca declara estes tipos à mão.
//!
//! Depois de mudar um tipo, rode `UPDATE_TYPES=1 cargo test -p pipedeck-core --test typescript`.

use pipedeck_core::{api, catalog, change, error, model};
use ts_rs::{Config, TS};

fn add<T: TS>(out: &mut String) {
    out.push_str("export ");
    out.push_str(&T::decl(&Config::default()));
    out.push_str("\n\n");
}

fn types() -> String {
    let mut out = String::from("// Gerado por crates/core/tests/typescript.rs. Não mude à mão.\n\n");
    add::<error::ErrorKind>(&mut out);
    add::<change::Op>(&mut out);
    add::<change::Totals>(&mut out);
    add::<model::Role>(&mut out);
    add::<model::AccessRole>(&mut out);
    add::<model::Connector>(&mut out);
    add::<model::Reference>(&mut out);
    add::<model::ConnectorState>(&mut out);
    add::<model::ConnectorStatus>(&mut out);
    add::<model::CheckState>(&mut out);
    add::<model::Check>(&mut out);
    add::<model::ObjectInfo>(&mut out);
    add::<model::ColumnInfo>(&mut out);
    add::<model::SyncMode>(&mut out);
    add::<model::SyncSpec>(&mut out);
    add::<model::StreamSpec>(&mut out);
    add::<model::OnError>(&mut out);
    add::<model::Step>(&mut out);
    add::<model::Limits>(&mut out);
    add::<model::PipelineSpec>(&mut out);
    add::<model::Want>(&mut out);
    add::<model::Phase>(&mut out);
    add::<model::PartState>(&mut out);
    add::<model::Part>(&mut out);
    add::<model::Parts>(&mut out);
    add::<model::Rates>(&mut out);
    add::<model::Lag>(&mut out);
    add::<model::LoadTrigger>(&mut out);
    add::<model::Load>(&mut out);
    add::<model::LoadState>(&mut out);
    add::<model::StreamStatus>(&mut out);
    add::<model::PipelineStatus>(&mut out);
    add::<model::Pipeline>(&mut out);
    add::<model::ConnectorBrief>(&mut out);
    add::<model::Sample>(&mut out);
    add::<model::DeadLetterState>(&mut out);
    add::<model::RejectedBy>(&mut out);
    add::<model::DeadLetter>(&mut out);
    add::<model::RecordPair>(&mut out);
    add::<model::Outcome>(&mut out);
    add::<model::VerificationState>(&mut out);
    add::<model::VerificationSummary>(&mut out);
    add::<model::Verification>(&mut out);
    add::<model::StreamVerification>(&mut out);
    add::<model::Level>(&mut out);
    add::<model::Event>(&mut out);
    add::<model::LogLine>(&mut out);
    add::<model::WorkerState>(&mut out);
    add::<model::Worker>(&mut out);
    add::<catalog::FieldKind>(&mut out);
    add::<catalog::Choice>(&mut out);
    add::<catalog::Field>(&mut out);
    add::<catalog::When>(&mut out);
    add::<catalog::Category>(&mut out);
    add::<catalog::DriverSpec>(&mut out);
    add::<catalog::Capabilities>(&mut out);
    add::<catalog::ParamKind>(&mut out);
    add::<catalog::Param>(&mut out);
    add::<catalog::StepGroup>(&mut out);
    add::<catalog::StepSpec>(&mut out);
    add::<catalog::Template>(&mut out);
    add::<catalog::TemplateStep>(&mut out);
    add::<catalog::FunctionSpec>(&mut out);
    add::<catalog::Catalog>(&mut out);
    add::<api::Leftover>(&mut out);
    add::<api::SourceLeftovers>(&mut out);
    add::<api::ForcedDelete>(&mut out);
    add::<api::ErrorBody>(&mut out);
    add::<api::Page<ts_rs::Dummy>>(&mut out);
    add::<api::SetupState>(&mut out);
    add::<api::SetupRequest>(&mut out);
    add::<api::LoginRequest>(&mut out);
    add::<api::SignupRequest>(&mut out);
    add::<api::Me>(&mut out);
    add::<api::UpdateMe>(&mut out);
    add::<api::UserState>(&mut out);
    add::<api::User>(&mut out);
    add::<api::CreateUser>(&mut out);
    add::<api::UpdateUser>(&mut out);
    add::<api::UpdateSettings>(&mut out);
    add::<api::Token>(&mut out);
    add::<api::CreateToken>(&mut out);
    add::<api::CreatedToken>(&mut out);
    add::<api::AuditEntry>(&mut out);
    add::<api::Change>(&mut out);
    add::<api::Settings>(&mut out);
    add::<api::SaveConnector>(&mut out);
    add::<api::ConnectorImpact>(&mut out);
    add::<api::SavedConnector>(&mut out);
    add::<api::TestConnector>(&mut out);
    add::<api::TestResult>(&mut out);
    add::<api::Objects>(&mut out);
    add::<api::CreatePipeline>(&mut out);
    add::<api::UpdatePipeline>(&mut out);
    add::<api::ValidationReport>(&mut out);
    add::<api::PipelineAction>(&mut out);
    add::<api::PreviewRequest>(&mut out);
    add::<api::Preview>(&mut out);
    add::<api::StepReport>(&mut out);
    add::<api::DeadLetterDecision>(&mut out);
    add::<api::DeadLetterAction>(&mut out);
    add::<api::DeadLetterPage>(&mut out);
    add::<api::DeadLetterDecided>(&mut out);
    add::<api::ReasonCount>(&mut out);
    add::<api::SchedulePreview>(&mut out);
    add::<api::Overview>(&mut out);
    add::<api::PipelineCounts>(&mut out);
    add::<api::ConnectorCounts>(&mut out);
    add::<api::Attention>(&mut out);
    add::<api::LiveStatus>(&mut out);
    out
}

#[test]
fn a_tela_usa_os_tipos_do_servidor() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../web/src/lib/api-types.ts");
    let types = types();
    if std::env::var_os("UPDATE_TYPES").is_some() {
        std::fs::write(path, &types).expect("grava os tipos");
    }
    let current = std::fs::read_to_string(path).unwrap_or_default();
    assert!(current == types, "os tipos mudaram. Rode UPDATE_TYPES=1 cargo test -p pipedeck-core --test typescript");
}
