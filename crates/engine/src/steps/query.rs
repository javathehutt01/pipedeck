//! A etapa `sql`: um `SELECT` linha a linha sobre a tabela `input`.

use std::{ops::ControlFlow, sync::Arc};

use arrow::datatypes::{DataType, SchemaRef};
use datafusion::{
    common::{DFSchemaRef, DataFusionError, TableReference, plan_datafusion_err},
    config::{ConfigOptions, Dialect},
    execution::context::SessionState,
    logical_expr::{
        AggregateUDF, Expr, HigherOrderUDF, LogicalPlan, LogicalTableSource, ScalarUDF, TableSource, WindowUDF,
        planner::{ContextProvider, ExprPlanner},
    },
    sql::{
        parser::Statement as DfStatement,
        planner::{ParserOptions, SqlToRel},
        sqlparser::ast::{
            Expr as SqlExpr, GroupByExpr, Query, Select, SetExpr, Statement, TableFactor, visit_expressions,
        },
    },
};
use pipedeck_core::{Error, Result};

use super::sql::{PLANNER, check_size, plan_error};

const FIX: &str = "Escreva SELECT colunas FROM input, com WHERE se precisar.";

fn refuse(what: &str) -> Error {
    Error::invalid(format!("A consulta {what}. Cada linha é tratada sozinha, e por isso só cabem colunas e filtro."))
        .with_fix(FIX)
}

/// Uma consulta conferida, ainda sem esquema.
#[derive(Debug, Clone)]
pub struct SelectQuery {
    statement: Statement,
    /// As colunas que ela cita.
    pub names: Vec<String>,
}

/// O que a consulta faz, já ligado a um esquema.
pub struct Planned {
    pub filter: Option<Expr>,
    /// O nome de saída e a expressão.
    pub columns: Vec<(String, Expr)>,
    pub schema: DFSchemaRef,
}

impl SelectQuery {
    pub fn parse(sql: &str) -> Result<Self> {
        let sql = sql.trim().trim_end_matches(';');
        check_size(sql)?;
        let parsed = PLANNER.sql_to_statement(sql, &Dialect::PostgreSQL).map_err(|e| plan_error(&e))?;
        let DfStatement::Statement(statement) = parsed else { return Err(refuse("não é um SELECT")) };
        let Statement::Query(query) = statement.as_ref() else { return Err(refuse("não é um SELECT")) };
        check_query(query)?;
        let mut names = Vec::new();
        _ = visit_expressions(statement.as_ref(), |e: &SqlExpr| {
            let name = match e {
                SqlExpr::Identifier(ident) => Some(&ident.value),
                SqlExpr::CompoundIdentifier(parts) => parts.last().map(|p| &p.value),
                _ => None,
            };
            if let Some(name) = name.filter(|n| !names.contains(*n)) {
                names.push(name.clone());
            }
            ControlFlow::<()>::Continue(())
        });
        Ok(Self { statement: *statement, names })
    }

    /// Informa se a consulta tem um `WHERE`.
    pub fn filters(&self) -> bool {
        let Statement::Query(query) = &self.statement else { return false };
        matches!(query.body.as_ref(), SetExpr::Select(select) if select.selection.is_some())
    }

    pub fn plan(&self, schema: &SchemaRef) -> Result<Planned> {
        let provider = Input { state: &PLANNER, table: Arc::new(LogicalTableSource::new(schema.clone())) };
        let options = ParserOptions::from(&PLANNER.config().options().sql_parser);
        let plan = SqlToRel::new_with_options(&provider, options)
            .sql_statement_to_plan(self.statement.clone())
            .map_err(|e| plan_error(&e))?;
        let LogicalPlan::Projection(projection) = plan else { return Err(refuse_plan(&plan)) };
        let (filter, input) = match projection.input.as_ref() {
            LogicalPlan::Filter(filter) => (Some(filter.predicate.clone()), filter.input.as_ref()),
            input => (None, input),
        };
        let scan = if let LogicalPlan::SubqueryAlias(alias) = input { alias.input.as_ref() } else { input };
        if !matches!(scan, LogicalPlan::TableScan(_)) {
            return Err(refuse_plan(scan));
        }
        let names = projection.schema.fields().iter().map(|f| f.name().clone());
        let columns: Vec<(String, Expr)> = names.zip(projection.expr.iter().cloned()).collect();
        for (i, (name, expr)) in columns.iter().enumerate() {
            if columns[..i].iter().any(|(n, _)| n == name) {
                return Err(Error::invalid(format!("Duas colunas da consulta se chamam {name}."))
                    .with_fix("Dê outro nome com AS."));
            }
            if !matches!(expr, Expr::Column(_) | Expr::Alias(_)) {
                return Err(Error::invalid("Uma coluna calculada da consulta está sem nome.")
                    .with_fix("Dê um nome com AS, como upper(nome) AS nome."));
            }
        }
        Ok(Planned { filter, columns, schema: input.schema().clone() })
    }
}

fn refuse_plan(plan: &LogicalPlan) -> Error {
    refuse(match plan {
        LogicalPlan::Aggregate(_) => "agrupa ou soma linhas",
        LogicalPlan::Window(_) => "usa uma janela de linhas",
        LogicalPlan::Join(_) | LogicalPlan::AsOfJoin(_) => "junta tabelas",
        LogicalPlan::Sort(_) => "ordena as linhas",
        LogicalPlan::Limit(_) => "limita o número de linhas",
        LogicalPlan::Distinct(_) => "tira linhas repetidas",
        LogicalPlan::Union(_) => "une consultas",
        LogicalPlan::Unnest(_) => "transforma uma linha em várias",
        LogicalPlan::EmptyRelation(_) | LogicalPlan::Values(_) => "não lê de input",
        _ => "usa uma subconsulta ou um recurso que não vale aqui",
    })
}

/// Os recursos que o plano lógico já teria reescrito ou recusado com uma mensagem em inglês.
fn check_query(query: &Query) -> Result<()> {
    let problem = if query.with.is_some() {
        Some("usa WITH")
    } else if query.order_by.is_some() {
        Some("ordena as linhas")
    } else if query.limit_clause.is_some() || query.fetch.is_some() {
        Some("limita o número de linhas")
    } else if !query.locks.is_empty() || query.for_clause.is_some() || !query.pipe_operators.is_empty() {
        Some("usa um recurso que não vale aqui")
    } else {
        match query.body.as_ref() {
            SetExpr::Select(select) => select_problem(select),
            SetExpr::SetOperation { .. } => Some("une consultas"),
            SetExpr::Values(_) => Some("não lê de input"),
            _ => Some("não é um SELECT simples"),
        }
    };
    problem.map_or(Ok(()), |p| Err(refuse(p)))
}

fn select_problem(select: &Select) -> Option<&'static str> {
    let grouped = match &select.group_by {
        GroupByExpr::All(_) => true,
        GroupByExpr::Expressions(columns, _) => !columns.is_empty(),
    };
    if select.distinct.is_some() {
        return Some("tira linhas repetidas");
    }
    if grouped || select.having.is_some() {
        return Some("agrupa ou soma linhas");
    }
    if select.qualify.is_some() || !select.named_window.is_empty() {
        return Some("usa uma janela de linhas");
    }
    if select.top.is_some() {
        return Some("limita o número de linhas");
    }
    if select.into.is_some() || !select.lateral_views.is_empty() || !select.sort_by.is_empty() {
        return Some("usa um recurso que não vale aqui");
    }
    let [from] = select.from.as_slice() else {
        return Some(if select.from.is_empty() { "não lê de input" } else { "junta tabelas" });
    };
    if !from.joins.is_empty() {
        return Some("junta tabelas");
    }
    match &from.relation {
        // O planejador ignora estes sem avisar, e a pessoa acharia que valem.
        TableFactor::Table { sample: Some(_), .. }
        | TableFactor::Table { version: Some(_), .. }
        | TableFactor::Table { with_ordinality: true, .. }
        | TableFactor::Table { json_path: Some(_), .. } => Some("usa um recurso que não vale aqui"),
        TableFactor::Table { partitions, index_hints, with_hints, .. }
            if !(partitions.is_empty() && index_hints.is_empty() && with_hints.is_empty()) =>
        {
            Some("usa um recurso que não vale aqui")
        }
        TableFactor::Table { name, args: None, .. } if name.to_string().trim_matches('"') == "input" => None,
        TableFactor::Table { .. } => Some("lê de uma tabela que não é input"),
        TableFactor::Derived { .. } => Some("usa uma subconsulta"),
        _ => Some("lê de uma tabela que não é input"),
    }
}

/// O catálogo que o planejador vê: a tabela `input` e as funções.
struct Input<'a> {
    state: &'a SessionState,
    table: Arc<dyn TableSource>,
}

impl ContextProvider for Input<'_> {
    fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>, DataFusionError> {
        if name.table() == "input" {
            Ok(self.table.clone())
        } else {
            Err(plan_datafusion_err!("só existe a tabela input"))
        }
    }
    fn get_expr_planners(&self) -> &[Arc<dyn ExprPlanner>] {
        self.state.expr_planners()
    }
    fn get_function_meta(&self, name: &str) -> Option<Arc<ScalarUDF>> {
        self.state.scalar_functions().get(name).cloned()
    }
    fn get_higher_order_meta(&self, name: &str) -> Option<Arc<HigherOrderUDF>> {
        self.state.higher_order_functions().get(name).cloned()
    }
    fn get_aggregate_meta(&self, name: &str) -> Option<Arc<AggregateUDF>> {
        self.state.aggregate_functions().get(name).cloned()
    }
    fn get_window_meta(&self, name: &str) -> Option<Arc<WindowUDF>> {
        self.state.window_functions().get(name).cloned()
    }
    fn get_variable_type(&self, _names: &[String]) -> Option<DataType> {
        None
    }
    fn options(&self) -> &ConfigOptions {
        self.state.config_options()
    }
    fn udf_names(&self) -> Vec<String> {
        self.state.scalar_functions().keys().cloned().collect()
    }
    fn higher_order_function_names(&self) -> Vec<String> {
        self.state.higher_order_functions().keys().cloned().collect()
    }
    fn udaf_names(&self) -> Vec<String> {
        self.state.aggregate_functions().keys().cloned().collect()
    }
    fn udwf_names(&self) -> Vec<String> {
        self.state.window_functions().keys().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{Field, Schema};

    use super::*;

    fn plan(sql: &str) -> Result<Planned> {
        let schema =
            Schema::new(vec![Field::new("id", DataType::Int64, true), Field::new("nome", DataType::Utf8, true)]);
        SelectQuery::parse(sql)?.plan(&Arc::new(schema))
    }

    #[test]
    fn aceita_colunas_e_filtro() {
        let planned = plan("SELECT id AS codigo, upper(nome) AS nome FROM input WHERE id > 1;").expect("plano");
        assert_eq!(planned.columns.iter().map(|(n, _)| n.as_str()).collect::<Vec<_>>(), ["codigo", "nome"]);
        assert!(planned.filter.is_some());
        assert_eq!(plan("SELECT *, i.id + 1 AS mais FROM input AS i").expect("plano").columns.len(), 3);
    }

    #[test]
    fn recusa_o_que_nao_e_linha_a_linha_com_uma_mensagem_clara() {
        for (sql, word) in [
            ("SELECT a.id FROM input a JOIN input b ON a.id = b.id", "junta"),
            ("SELECT a.id FROM input a, input b", "junta"),
            ("SELECT count(*) AS n FROM input", "agrupa"),
            ("SELECT nome FROM input GROUP BY nome", "agrupa"),
            ("SELECT row_number() OVER () AS n FROM input", "janela"),
            ("SELECT id FROM input LIMIT 1", "limita"),
            ("SELECT id FROM input ORDER BY id", "ordena"),
            ("SELECT DISTINCT id FROM input", "repetidas"),
            ("SELECT id FROM (SELECT id FROM input) x", "subconsulta"),
            ("SELECT id FROM input UNION ALL SELECT id FROM input", "une"),
            ("WITH a AS (SELECT 1) SELECT id FROM input", "WITH"),
            ("SELECT id FROM outra", "não é input"),
            ("SELECT id FROM input TABLESAMPLE (10)", "não vale aqui"),
            ("DELETE FROM input", "SELECT"),
            ("SELECT 1 AS um", "não lê"),
            ("SELECT upper(nome) FROM input", "sem nome"),
        ] {
            let Err(error) = plan(sql) else { panic!("{sql} foi aceita") };
            assert!(error.message.contains(word), "{sql}: {}", error.message);
            assert!(error.fix.is_some());
        }
    }
}
