//! A strict reader for the YAML subset configuration needs: mappings, sequences and scalars, with
//! scalars kept as written. Repeated keys, aliases and second documents are errors.

use yaml_rust2::parser::{Event, Parser};
use yaml_rust2::scanner::{Marker, TScalarStyle};

const MAX_DEPTH: usize = 32;

#[derive(Clone, Debug, PartialEq)]
pub enum Node {
    Null,
    Text(String),
    List(Vec<Node>),
    Map(Vec<(String, Node)>),
}

impl Node {
    pub fn get(&self, key: &str) -> Option<&Node> {
        match self {
            Node::Map(entries) => entries.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }

    /// The child mapping entry for `key`, created if missing. Turns a non-mapping into a mapping.
    pub fn entry(&mut self, key: &str) -> &mut Node {
        if !matches!(self, Node::Map(_)) {
            *self = Node::Map(Vec::new());
        }
        let Node::Map(entries) = self else { unreachable!() };
        let at = entries.iter().position(|(k, _)| k == key).unwrap_or_else(|| {
            entries.push((key.to_owned(), Node::Null));
            entries.len() - 1
        });
        &mut entries[at].1
    }
}

/// Parses the file. Errors name a position and never quote the file, which may hold secrets.
pub fn parse(text: &str) -> Result<Node, String> {
    let mut parser = Parser::new_from_str(text);
    let mut next = || {
        parser.next_token().map_err(|e| at("failed to parse YAML", e.marker()))
    };
    let mut root = Node::Null;
    let mut documents = 0;
    loop {
        let (event, mark) = next()?;
        match event {
            Event::StreamEnd => return Ok(root),
            Event::DocumentStart => {
                documents += 1;
                if documents > 1 {
                    return Err(at("only one YAML document is allowed", &mark));
                }
                let first = next()?;
                root = node(first, &mut next, 0)?;
            }
            _ => {}
        }
    }
}

fn at(problem: &str, mark: &Marker) -> String {
    format!(
        "{problem} at line {}, column {} (the line is not shown because the file may hold secrets).",
        mark.line(),
        mark.col() + 1
    )
}

fn node(
    (event, mark): (Event, Marker),
    next: &mut impl FnMut() -> Result<(Event, Marker), String>,
    depth: usize,
) -> Result<Node, String> {
    if depth > MAX_DEPTH {
        return Err(at("YAML nested too deeply", &mark));
    }
    match event {
        Event::Scalar(text, style, ..) => Ok(match style {
            TScalarStyle::Plain if matches!(text.as_str(), "" | "~" | "null" | "Null" | "NULL") => Node::Null,
            _ => Node::Text(text),
        }),
        Event::SequenceStart(..) => {
            let mut items = Vec::new();
            loop {
                match next()? {
                    (Event::SequenceEnd, _) => return Ok(Node::List(items)),
                    item => items.push(node(item, next, depth + 1)?),
                }
            }
        }
        Event::MappingStart(..) => {
            let mut entries: Vec<(String, Node)> = Vec::new();
            loop {
                let (key, mark) = match next()? {
                    (Event::MappingEnd, _) => return Ok(Node::Map(entries)),
                    (Event::Scalar(key, ..), mark) => (key, mark),
                    (_, mark) => return Err(at("a mapping key must be a plain scalar", &mark)),
                };
                if entries.iter().any(|(k, _)| *k == key) {
                    return Err(at("a key is repeated in the same mapping", &mark));
                }
                let value = next()?;
                let value = node(value, next, depth + 1)?;
                entries.push((key, value));
            }
        }
        Event::Alias(_) => Err(at("YAML aliases are not supported", &mark)),
        _ => Err(at("unexpected YAML content", &mark)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_scalars_as_written() {
        let n = parse("a: 007\nb: ~\nc: 'null'\nd: [1, x]\ne:\n  f.g: yes\n").unwrap();
        assert_eq!(n.get("a"), Some(&Node::Text("007".into())));
        assert_eq!(n.get("b"), Some(&Node::Null));
        assert_eq!(n.get("c"), Some(&Node::Text("null".into())));
        assert_eq!(n.get("d"), Some(&Node::List(vec![Node::Text("1".into()), Node::Text("x".into())])));
        assert_eq!(n.get("e").unwrap().get("f.g"), Some(&Node::Text("yes".into())));
        assert_eq!(parse("# nothing\n"), Ok(Node::Null));
    }

    #[test]
    fn rejects_trouble_without_quoting_the_file() {
        for text in ["a: 1\na: hunter2\n", "a: &x hunter2\nb: *x\n", "a: [hunter2\n", "a: 1\n---\nb: hunter2\n", "? [hunter2]\n: 1\n"] {
            let e = parse(text).unwrap_err();
            assert!(e.contains("line") && !e.contains("hunter2"), "{e}");
        }
        assert!(parse(&"[".repeat(100_000)).is_err());
    }
}
