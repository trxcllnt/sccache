// Copyright 2026 Mozilla
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Benchmarks for the dependencies cache.
//!
//! They are kept out of `sccache_bench.rs` so that adding them does not change
//! the code layout, and with it the simulated results, of the benchmarks there.

use divan::{Bencher, black_box};
use sccache::{Dependencies, SourceFileCache, SourceFileDeps, SourceFileMeta, util::Digest};
use std::{path::PathBuf, time::Duration};

/// Number of headers in the dependencies cache entry, about what a C++ file
/// including a few standard headers pulls in.
const INCLUDES: usize = 300;

/// About 4KB of header-like content, different for each `index`.
fn header_contents(index: usize) -> Vec<u8> {
    let lines = [
        "#define MACRO_NAME value\n",
        "struct MyStruct { int field; };\n",
        "template<typename T> class Container {};\n",
        "extern \"C\" void c_function(int x, int y);\n",
        "// This is a comment line\n",
    ];
    let mut contents: Vec<u8> = (0..150)
        .flat_map(|i| lines[i % lines.len()].bytes())
        .collect();
    contents.extend_from_slice(format!("// header {index}\n").as_bytes());
    contents
}

/// A dependencies cache entry whose result lists `INCLUDES` headers, written
/// in a temporary directory that has to be kept alive while the entry is used.
fn dependencies_cache_entry() -> (tempfile::TempDir, SourceFileDeps) {
    let dir = tempfile::tempdir().unwrap();
    let headers = dir.path().join("include/c++/14/bits");
    std::fs::create_dir_all(&headers).unwrap();
    let includes = (0..INCLUDES)
        .map(|i| {
            let contents = header_contents(i);
            let path = headers.join(format!("stl_header_{i}.h"));
            let digest = Digest::new()
                .with_reader_sync(contents.as_slice())
                .unwrap()
                .finish();
            std::fs::write(&path, &contents).unwrap();
            SourceFileMeta {
                path: path.into(),
                digest,
                fsize: 0,
                ..Default::default()
            }
        })
        .collect::<Vec<_>>();
    // Real headers are rarely written right before a build, and sccache may
    // not trust the timestamps of files changed in the last couple of
    // seconds, so let the ones just written settle like real ones.
    std::thread::sleep(Duration::from_millis(2500));
    let mut entry = SourceFileDeps::new(
        "source_and_args_key".into(),
        SourceFileMeta {
            path: PathBuf::from("source.c").into(),
            digest: "source_key".into(),
            ..Default::default()
        },
    );
    entry.add_revision(
        "object_key",
        Dependencies {
            sources: includes,
            ..Default::default()
        },
        "",
    );
    (dir, entry)
}

/// Benchmark a direct-mode lookup: checking that none of the headers a
/// cached compilation included has changed, which happens on every
/// direct-mode cache hit.
#[divan::bench]
fn preprocessor_cache_lookup(bencher: Bencher) {
    let compile_timestamp = chrono::Utc::now();
    let source_file_cache = SourceFileCache::default();
    let (_dir, mut entry) = dependencies_cache_entry();
    // Measure the steady state of rebuilds: the headers were already looked
    // at by an earlier build. CodSpeed may run the benchmark only once, which
    // would otherwise measure a first lookup instead.
    assert!(
        entry
            .find_dependencies(&source_file_cache, compile_timestamp, false, "")
            .1
            .is_some()
    );

    bencher.bench_local(|| {
        let (_, digest) = entry.find_dependencies(&source_file_cache, compile_timestamp, false, "");
        assert!(digest.is_some());
        black_box(digest)
    });
}

/// Benchmark reading a dependencies cache entry back from its stored form,
/// which happens on every direct-mode lookup.
#[divan::bench]
fn dependencies_cache_entry_decode(bencher: Bencher) {
    let (_dir, entry) = dependencies_cache_entry();
    let buf = entry.into_buffer().unwrap();

    bencher.bench(|| black_box(SourceFileDeps::from_buffer(black_box(buf.clone())).unwrap()));
}

fn main() {
    divan::main();
}
