//! Words that similarity scores overlook, although they reverse or change what a text says.
use std::collections::HashSet;

const NEGATIONS: &[&str] = &[
    // English. Contractions are split at the apostrophe, as in `isn't`.
    "not", "no", "never", "none", "without", "cannot", "aren", "couldn", "didn", "doesn", "don",
    "hadn", "hasn", "haven", "isn", "mustn", "shouldn", "wasn", "weren", "won", "wouldn",
    // Portuguese. `no` is also a preposition there.
    "não", "nao", "nunca", "jamais", "nenhum", "nenhuma", "nem", "sem",
    // French and Spanish.
    "ne", "pas", "aucun", "aucune", "sans", "sin", "ningún", "ningun", "ninguno", "ninguna",
    "tampoco", // Written without the apostrophe.
    "dont", "isnt", "wont", "cant",
];

fn words(text: &str) -> impl Iterator<Item = String> + '_ {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|word| !word.is_empty())
        .map(str::to_lowercase)
}

/// Whether `text` contains an explicit negation in English, Portuguese, French or Spanish.
#[must_use]
pub fn has_negation(text: &str) -> bool {
    words(text).any(|word| NEGATIONS.contains(&word.as_str()))
}

/// Whether an event can be about what a subscriber asked for, as far as negations and numbers
/// tell: both texts are negated or neither is, and the event names every number of the interest.
///
/// This only rules matches out. It does not understand either text.
#[must_use]
pub fn may_be_about(event: &str, interest: &str) -> bool {
    let named: HashSet<String> = words(event).collect();
    has_negation(event) == has_negation(interest)
        && words(interest)
            .filter(|word| word.chars().any(char::is_numeric))
            .all(|number| named.contains(&number))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn negations_and_numbers_rule_matches_out() {
        for (event, interest, expected) in [
            ("payment was approved", "payment approved", true),
            ("payment was never approved", "payment approved", false),
            ("The hotel isn't open", "hotel open", false),
            ("The hotel isn't open", "hotel not open", true),
            ("hotel NÃO fechado", "hotel fechado", false),
            ("l'hôtel n'est pas fermé", "hôtel fermé", false),
            ("order 1001 shipped", "order shipped", true),
            ("order 1001 shipped", "order 1001 shipped", true),
            ("order 1001 shipped", "order 1002 shipped", false),
            ("order shipped", "order 1002 shipped", false),
            ("notable hotel", "hotel", true),
        ] {
            assert_eq!(
                may_be_about(event, interest),
                expected,
                "{event} | {interest}"
            );
        }
    }
}
