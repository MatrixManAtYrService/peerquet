use std::fs;
use std::path::PathBuf;

use peerquet_cli::publish::publish;
use peerquet_core::manifest::Manifest;
use peerquet_store::verified::{hashes_path, hex};

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("peerquet-test-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(dir.join("sub")).unwrap();
    dir
}

#[test]
fn publishing_describes_the_folder_and_republishing_follows_changes() {
    let dir = scratch("publish");
    fs::write(dir.join("a.bin"), vec![1u8; 50_000]).unwrap();
    fs::write(dir.join("sub/b.bin"), b"small").unwrap();
    fs::write(dir.join("sub/empty"), b"").unwrap();

    let first = publish(&dir, Some("snap".into())).unwrap();
    let paths: Vec<_> = first.manifest.files.keys().map(String::as_str).collect();
    assert_eq!(paths, ["a.bin", "sub/b.bin", "sub/empty"]);
    assert_eq!(first.manifest.files["a.bin"].length, 50_000);
    assert_eq!(first.manifest.files["sub/empty"].root, None);

    // What's on disk is what was returned, and the id names it.
    let encoded = fs::read(dir.join(".peerquet/manifest")).unwrap();
    assert_eq!(Manifest::decode(&encoded).unwrap(), first.manifest);
    assert_eq!(Manifest::id_of(&encoded), first.id);
    assert_eq!(
        fs::read_to_string(dir.join(".peerquet/id")).unwrap().trim(),
        hex(&first.id)
    );
    let a_root = first.manifest.files["a.bin"].root.unwrap();
    assert_eq!(
        fs::read(dir.join(hashes_path(&a_root))).unwrap().len(),
        4 * 32
    );
    assert!(dir.join(".peerquet/snap.torrent").exists());

    // Publishing again changes nothing: .peerquet isn't part of the snapshot.
    assert_eq!(publish(&dir, Some("snap".into())).unwrap().id, first.id);

    // A changed file changes the id, and its old hashes go.
    fs::write(dir.join("a.bin"), vec![2u8; 50_000]).unwrap();
    let second = publish(&dir, Some("snap".into())).unwrap();
    assert_ne!(second.id, first.id);
    assert!(!dir.join(hashes_path(&a_root)).exists());
    assert_eq!(
        second.manifest.files["sub/b.bin"],
        first.manifest.files["sub/b.bin"]
    );

    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_pointer_names_the_published_snapshot_and_can_be_signed() {
    use peerquet_cli::pointer::{Options, keygen, pointer};
    use peerquet_core::pointer::{Pointer, parse_key};

    let dir = scratch("pointer");
    fs::write(dir.join("a.bin"), vec![2u8; 20_000]).unwrap();
    let options = |key| Options {
        trackers: vec!["wss://tracker.example/".into()],
        bases: vec!["data/".into()],
        stun: vec![],
        seq: Some(5),
        key,
    };
    // Nothing to point at yet.
    let error = pointer(&dir, options(None)).unwrap_err();
    assert!(format!("{error:#}").contains("peerquet manifest"));

    let published = publish(&dir, Some("snap".into())).unwrap();
    let plain = pointer(&dir, options(None)).unwrap();
    assert_eq!(plain.id, published.id);
    assert_eq!(plain.name.as_deref(), Some("snap"));
    assert_eq!((plain.seq, plain.signed), (5, None));

    let key_file = dir.join(".key");
    let public = parse_key(&keygen(&key_file).unwrap()).unwrap();
    assert!(keygen(&key_file).is_err(), "a key is never overwritten");
    let signed = pointer(&dir, options(Some(&key_file))).unwrap();
    let reread = Pointer::from_json(&signed.to_json()).unwrap();
    reread.verify(&public).unwrap();
    assert_eq!(reread.id, published.id);
}
