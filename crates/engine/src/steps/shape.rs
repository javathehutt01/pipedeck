//! O que se sabe das colunas em cada ponto do caminho, sem olhar os dados.

use std::{collections::BTreeSet, sync::Arc};

use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};

/// De onde uma coluna vem.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Trace {
    /// As colunas da origem de que ela depende.
    pub roots: BTreeSet<String>,
    /// Uma máscara juntou valores diferentes em um só. Uma coluna assim não serve de chave.
    pub merged: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Shape {
    /// Todas as colunas são opcionais: uma exclusão só traz a chave.
    pub schema: SchemaRef,
    pub traces: Vec<Trace>,
    /// Colunas que a origem não mandou. Elas ficam no lote como nulos, para manter o lugar e o nome.
    pub unset: Vec<bool>,
    /// Nomes que uma etapa tirou.
    pub removed: BTreeSet<String>,
}

impl Shape {
    pub fn of_source(schema: &SchemaRef, unset: &[String]) -> Self {
        let mut fields: Vec<FieldRef> =
            schema.fields().iter().map(|f| Arc::new(f.as_ref().clone().with_nullable(true))).collect();
        let known = fields.len();
        // O tipo nulo se encaixa em qualquer expressão, e a origem não disse qual é o de verdade.
        fields.extend(unset.iter().map(|name| Arc::new(Field::new(name, DataType::Null, true))));
        let trace = |f: &FieldRef| Trace { roots: BTreeSet::from([f.name().clone()]), merged: false };
        Self {
            traces: fields.iter().map(trace).collect(),
            unset: (0..fields.len()).map(|i| i >= known).collect(),
            schema: Arc::new(Schema::new(fields)),
            removed: BTreeSet::new(),
        }
    }

    pub fn index(&self, name: &str) -> Option<usize> {
        self.schema.fields().iter().position(|f| f.name() == name)
    }
    pub fn is_unset(&self, name: &str) -> bool {
        self.index(name).is_some_and(|i| self.unset[i])
    }

    /// A origem de um valor calculado a partir de algumas colunas.
    pub fn trace_of(&self, reads: &[String]) -> Trace {
        let mut out = Trace::default();
        for i in reads.iter().filter_map(|name| self.index(name)) {
            out.roots.extend(self.traces[i].roots.iter().cloned());
            out.merged |= self.traces[i].merged;
        }
        out
    }
}

/// As colunas de saída de uma etapa enquanto ela é montada. `V` diz como calcular cada uma.
pub struct Draft<V> {
    pub columns: Vec<(FieldRef, Trace, bool, V)>,
    pub removed: BTreeSet<String>,
}

impl<V> Draft<V> {
    pub fn empty(shape: &Shape) -> Self {
        Self { columns: Vec::new(), removed: shape.removed.clone() }
    }

    /// Começa com todas as colunas passando sem mudança.
    pub fn keeping(shape: &Shape, pass: impl Fn(usize) -> V) -> Self {
        let mut draft = Self::empty(shape);
        draft.columns = (0..shape.traces.len())
            .map(|i| (shape.schema.fields()[i].clone(), shape.traces[i].clone(), shape.unset[i], pass(i)))
            .collect();
        draft
    }

    /// Troca a coluna de mesmo nome, no lugar dela, ou acrescenta no fim.
    pub fn set(&mut self, field: Field, trace: Trace, value: V) {
        let column = (Arc::new(field), trace, false, value);
        match self.columns.iter_mut().find(|(f, ..)| f.name() == column.0.name()) {
            Some(old) => *old = column,
            None => self.columns.push(column),
        }
    }

    pub fn finish(self) -> (Arc<Shape>, Vec<V>) {
        let mut fields = Vec::with_capacity(self.columns.len());
        let (mut traces, mut unset, mut values) = (Vec::new(), Vec::new(), Vec::new());
        for (field, trace, missing, value) in self.columns {
            fields.push(field);
            traces.push(trace);
            unset.push(missing);
            values.push(value);
        }
        let mut removed = self.removed;
        removed.retain(|name| !fields.iter().any(|f| f.name() == name));
        (Arc::new(Shape { schema: Arc::new(Schema::new(fields)), traces, unset, removed }), values)
    }

    /// O nome que duas colunas dividem, quando há.
    pub fn repeated(&self) -> Option<&str> {
        let mut seen = BTreeSet::new();
        self.columns.iter().map(|(f, ..)| f.name().as_str()).find(|name| !seen.insert(*name))
    }
}
