//! Embeds the schemas' fixtures (`schemas/fixtures/{valid,invalid}/<schema>.<case>.json`)
//! so `ex11-lab schemas` can prove, from the image, that they pass and fail as labelled.
use std::fmt::Write;
use std::path::Path;

fn main() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schemas");
    println!("cargo:rerun-if-changed={}", dir.display());
    let mut out = String::from("pub static FIXTURES: &[Fixture] = &[\n");
    for (label, valid) in [("valid", true), ("invalid", false)] {
        let sub = dir.join("fixtures").join(label);
        println!("cargo:rerun-if-changed={}", sub.display());
        let mut files: Vec<_> = std::fs::read_dir(&sub)
            .unwrap_or_else(|e| panic!("{}: {e}", sub.display()))
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|x| x == "json"))
            .collect();
        files.sort();
        for path in files {
            let stem = path.file_stem().unwrap().to_string_lossy().into_owned();
            let mut parts = stem.splitn(3, '.');
            let schema = format!(
                "{}.{}",
                parts.next().unwrap(),
                parts.next().expect("<schema>.v<N>.<case>.json")
            );
            let case = parts.next().expect("<schema>.v<N>.<case>.json");
            writeln!(
                out,
                "    Fixture {{ schema: {schema:?}, case: {case:?}, valid: {valid}, json: include_str!({:?}) }},",
                path.canonicalize().unwrap().display()
            )
            .unwrap();
        }
    }
    out.push_str("];\n");
    std::fs::write(
        Path::new(&std::env::var("OUT_DIR").unwrap()).join("fixtures.rs"),
        out,
    )
    .unwrap();
}
