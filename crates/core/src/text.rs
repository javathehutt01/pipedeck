//! Como um número aparece em um texto para a pessoa.

/// Os milhares com ponto, como em `2.707.751`.
pub fn thousands(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push('.');
        }
        out.push(c);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn os_milhares_tem_ponto() {
        let texts = [0, 999, 1000, 65_432, 2_707_751].map(thousands);
        assert_eq!(texts, ["0", "999", "1.000", "65.432", "2.707.751"]);
    }
}
