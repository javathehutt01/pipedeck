//! Limpeza e conferência de textos brasileiros. As etapas e as funções das expressões usam as mesmas regras.

use std::sync::LazyLock;

use regex::Regex;
use unicode_normalization::{UnicodeNormalization, char::is_combining_mark};

/// Um padrão escrito aqui no código.
fn pattern(source: &str) -> Regex {
    // Os padrões são constantes deste arquivo, e os testes passam por todos.
    #[allow(clippy::unwrap_used)]
    Regex::new(source).unwrap()
}

static EMAIL: LazyLock<Regex> = LazyLock::new(|| pattern(r"^[^\s@]+@[^\s@]+\.[^\s@]{2,}$"));
// O grupo de milhar não começa com zero: `0.500` é meio, e não quinhentos.
static BR_NUMBER: LazyLock<Regex> = LazyLock::new(|| pattern(r"^([1-9][0-9]{0,2}(\.[0-9]{3})+|[0-9]+)(,[0-9]+)?$"));
static PLAIN_NUMBER: LazyLock<Regex> = LazyLock::new(|| pattern(r"^[0-9]+\.[0-9]+$"));

pub fn digits(s: &str) -> String {
    s.chars().filter(char::is_ascii_digit).collect()
}

/// Letras e dígitos, em maiúsculas. O CNPJ aceita letras desde julho de 2026.
fn alphanumeric(s: &str) -> String {
    s.chars().filter(char::is_ascii_alphanumeric).map(|c| c.to_ascii_uppercase()).collect()
}

pub fn without_accents(s: &str) -> String {
    s.nfd().filter(|c| !is_combining_mark(*c)).nfc().collect()
}

fn repeated(d: &[u8]) -> bool {
    d.iter().all(|c| *c == d[0])
}

/// O CPF só com dígitos, quando ele é válido.
pub fn cpf(s: &str) -> Option<String> {
    let text = digits(s);
    let d = text.as_bytes();
    if d.len() != 11 || repeated(d) {
        return None;
    }
    let ok = (9..=10).all(|n| {
        let sum: usize = (0..n).map(|i| usize::from(d[i] - b'0') * (n + 1 - i)).sum();
        sum * 10 % 11 % 10 == usize::from(d[n] - b'0')
    });
    ok.then_some(text)
}

/// O CNPJ sem pontuação, quando ele é válido. Uma letra vale o código dela menos 48, como na regra da Receita.
pub fn cnpj(s: &str) -> Option<String> {
    let text = alphanumeric(s);
    let d = text.as_bytes();
    if d.len() != 14 || repeated(d) || !d[12..].iter().all(u8::is_ascii_digit) {
        return None;
    }
    let ok = (12..=13).all(|n| {
        let sum: usize = (0..n).rev().zip((2..=9).cycle()).map(|(i, w)| usize::from(d[i] - b'0') * w).sum();
        let digit = 11 - sum % 11;
        usize::from(d[n] - b'0') == if digit >= 10 { 0 } else { digit }
    });
    ok.then_some(text)
}

pub fn format_cpf(s: &str) -> Option<String> {
    cpf(s).map(|d| format!("{}.{}.{}-{}", &d[..3], &d[3..6], &d[6..9], &d[9..]))
}

pub fn format_cnpj(s: &str) -> Option<String> {
    cnpj(s).map(|d| format!("{}.{}.{}/{}-{}", &d[..2], &d[2..5], &d[5..8], &d[8..12], &d[12..]))
}

pub fn is_email(s: &str) -> bool {
    EMAIL.is_match(s)
}

/// O telefone no formato E.164, com o Brasil quando não há código de país.
fn phone(s: &str) -> Option<String> {
    let plus = s.trim_start().starts_with('+');
    let all = digits(s);
    if plus && !all.starts_with("55") {
        return (8..=15).contains(&all.len()).then(|| format!("+{all}"));
    }
    let local = if matches!(all.len(), 12 | 13) { all.strip_prefix("55").unwrap_or(&all) } else { &all };
    let local = local.strip_prefix('0').unwrap_or(local);
    matches!(local.len(), 10 | 11).then(|| format!("+55{local}"))
}

/// `R$ 1.234,56` em `1234.56`. Um número que já tem ponto decimal, como `1234.56`, fica como está: tirar o ponto dele
/// multiplicaria o valor por cem.
pub fn decimal_br(s: &str) -> Option<String> {
    let clean: String = s.chars().filter(|c| !c.is_whitespace()).collect();
    if clean.is_empty() {
        return Some(clean);
    }
    let first = clean.strip_prefix('-');
    let body = first.unwrap_or(&clean);
    let body = body.strip_prefix("R$").unwrap_or(body);
    let second = if first.is_none() { body.strip_prefix('-') } else { None };
    let body = second.unwrap_or(body);
    let number = if BR_NUMBER.is_match(body) {
        body.replace('.', "").replace(',', ".")
    } else if PLAIN_NUMBER.is_match(body) {
        body.to_owned()
    } else {
        return None;
    };
    Some(if first.or(second).is_some() { format!("-{number}") } else { number })
}

/// Uma limpeza da etapa `normalize`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cleanup {
    Trim,
    Spaces,
    Lower,
    Upper,
    NoAccents,
    Digits,
    Cpf,
    Cnpj,
    Cep,
    Phone,
    Email,
    DecimalBr,
}

impl Cleanup {
    /// Na ordem em que a tela mostra: o valor na configuração, o texto e a limpeza.
    pub const ALL: [(&'static str, &'static str, Self); 12] = [
        ("trim", "Tirar espaços das pontas", Self::Trim),
        ("spaces", "Tirar espaços repetidos", Self::Spaces),
        ("lower", "Minúsculas", Self::Lower),
        ("upper", "Maiúsculas", Self::Upper),
        ("no_accents", "Tirar acentos", Self::NoAccents),
        ("digits", "Deixar só dígitos", Self::Digits),
        ("cpf", "Limpar CPF", Self::Cpf),
        ("cnpj", "Limpar CNPJ", Self::Cnpj),
        ("cep", "Limpar CEP", Self::Cep),
        ("phone", "Formatar telefone", Self::Phone),
        ("email", "Limpar e-mail", Self::Email),
        ("decimal_br", "Número brasileiro (1.234,56)", Self::DecimalBr),
    ];

    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.iter().find(|(name, ..)| *name == s).map(|(.., c)| *c)
    }

    /// O texto limpo, ou o que o valor deveria ser.
    pub fn apply(self, s: &str) -> Result<String, &'static str> {
        match self {
            Self::Trim => Ok(s.trim().to_owned()),
            Self::Spaces => Ok(s.split_whitespace().collect::<Vec<_>>().join(" ")),
            Self::Lower => Ok(s.to_lowercase()),
            Self::Upper => Ok(s.to_uppercase()),
            Self::NoAccents => Ok(without_accents(s)),
            Self::Digits => Ok(digits(s)),
            Self::Cpf => cpf(s).ok_or("um CPF válido"),
            Self::Cnpj => cnpj(s).ok_or("um CNPJ válido"),
            Self::Cep => Some(digits(s)).filter(|d| d.len() == 8).ok_or("um CEP válido"),
            Self::Phone => phone(s).ok_or("um telefone válido"),
            Self::Email => Some(s.trim().to_lowercase()).filter(|e| is_email(e)).ok_or("um e-mail válido"),
            Self::DecimalBr => decimal_br(s).ok_or("um número brasileiro válido"),
        }
    }
}

/// Troca por `*` tudo menos os últimos `keep` caracteres. Um valor curto some inteiro.
pub fn partial(s: &str, keep: usize) -> String {
    let len = s.chars().count();
    let hidden = if keep >= len { len } else { len - keep };
    s.chars().enumerate().map(|(i, c)| if i < hidden { '*' } else { c }).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpf_e_cnpj_conferem_os_digitos() {
        assert_eq!(cpf("529.982.247-25").as_deref(), Some("52998224725"));
        assert_eq!(format_cpf("52998224725").as_deref(), Some("529.982.247-25"));
        for bad in ["529.982.247-26", "111.111.111-11", "", "123"] {
            assert_eq!(cpf(bad), None, "{bad}");
        }
        assert_eq!(format_cnpj("11222333000181").as_deref(), Some("11.222.333/0001-81"));
        // Exemplo da Receita Federal para o CNPJ com letras.
        assert_eq!(cnpj("12.abc.345/01de-35").as_deref(), Some("12ABC34501DE35"));
        assert_eq!(cnpj("12.ABC.345/01DE-36"), None);
    }

    #[test]
    fn numero_brasileiro_nao_muda_de_valor() {
        for (given, want) in [
            ("1.234,56", "1234.56"),
            ("1.234", "1234"),
            ("10,5", "10.5"),
            ("1234.56", "1234.56"),
            ("0.500", "0.500"),
            ("-0.125", "-0.125"),
            ("R$ 1.234.567,00", "1234567.00"),
            ("-R$ 5,00", "-5.00"),
            ("R$ -5,00", "-5.00"),
            (" ", ""),
        ] {
            assert_eq!(decimal_br(given).as_deref(), Some(want), "{given}");
        }
        for bad in ["1,234.56", "1,2,3", "R$", "abc", "1.23.4", "--5", "0.500,00"] {
            assert_eq!(decimal_br(bad), None, "{bad}");
        }
    }

    #[test]
    fn limpezas_de_texto() {
        for (kind, given, want) in [
            ("trim", "  Ana   Maria ", "Ana   Maria"),
            ("spaces", "  Ana   Maria ", "Ana Maria"),
            ("no_accents", "São João", "Sao Joao"),
            ("phone", "(11) 98765-4321", "+5511987654321"),
            ("phone", "+1 212 555 0100", "+12125550100"),
            ("email", " Ana@Loja.COM ", "ana@loja.com"),
            ("cep", "01310-100", "01310100"),
        ] {
            let kind = Cleanup::parse(kind).expect("limpeza");
            assert_eq!(kind.apply(given).as_deref(), Ok(want));
        }
        assert!(Cleanup::Phone.apply("055 11 3333-4444").is_err());
        assert!(Cleanup::Email.apply("ana@loja").is_err());
    }

    #[test]
    fn valor_curto_nao_aparece_inteiro() {
        assert_eq!(partial("12345678", 4), "****5678");
        assert_eq!(partial("1234", 4), "****");
        assert_eq!(partial("ação", 2), "**ão");
    }
}
