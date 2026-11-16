use super::*;
use crate::working_copy::{WorkingCopy, WorkingCopyRead};
use std::io::Write;

#[test]
fn resolution_preserves_multiple_kept_ranges_in_one_vertex() -> Result<(), anyhow::Error> {
    let base = b"Paragraph 1.\n\nParagraph 2.\n\nParagraph 4.\n\n";
    let edits: [&[u8]; 2] = [
        b"A0 edits p0.\n\nParagraph 2.\n\nParagraph 4.\n\n",
        b"C0 inserted at 1.\n\nC0 inserted at 2.\n\nParagraph 1.\n\nParagraph 2.\n\n",
    ];
    let resolved = b"Resolved.\n\nParagraph 4.\n\n";
    let changes = changestore::memory::Memory::new();
    let env = pristine::sanakirja::Pristine::new_anon()?;
    let txn = env.arc_txn_begin()?;
    let repo = working_copy::memory::Memory::new();
    let origin = txn
        .write()
        .open_or_create_channel(&SmallString::from_str("origin"))?;
    repo.add_file("file", base.to_vec());
    txn.write().add_file("file", 0)?;
    let init = record_all(&repo, &changes, &txn, &origin, "")?;
    let mut hashes = Vec::new();
    for (i, text) in edits.iter().enumerate() {
        let channel = txn
            .write()
            .open_or_create_channel(&SmallString::from_str(&format!("author{i}")))?;
        apply::apply_change(&changes, &mut *txn.write(), &mut *channel.write(), &init)?;
        output::output_repository_no_pending(
            &repo, &changes, &txn, &channel, "", true, None, 1, 0,
        )?;
        repo.write_file("file", Inode::ROOT)?.write_all(text)?;
        hashes.push(record_all(&repo, &changes, &txn, &channel, "")?);
    }
    for order in [[0, 1], [1, 0]] {
        let channel = txn
            .write()
            .open_or_create_channel(&SmallString::from_str(&format!("merge{}", order[0])))?;
        for hash in [&init, &hashes[order[0]], &hashes[order[1]]] {
            apply::apply_change(&changes, &mut *txn.write(), &mut *channel.write(), hash)?;
        }
        output::output_repository_no_pending(
            &repo, &changes, &txn, &channel, "", true, None, 1, 0,
        )?;
        repo.write_file("file", Inode::ROOT)?.write_all(resolved)?;
        let resolution = record_all(&repo, &changes, &txn, &channel, "")?;
        let mut actual = Vec::new();
        for _ in 0..3 {
            repo.remove_path("file", false)?;
            output::output_repository_no_pending(
                &repo, &changes, &txn, &channel, "", true, None, 1, 0,
            )?;
            actual.clear();
            repo.read_file("file", &mut actual)?;
            assert_eq!(
                String::from_utf8_lossy(&actual),
                String::from_utf8_lossy(resolved),
                "recorded resolution in order {order:?}"
            );
        }
        let clone = txn
            .write()
            .open_or_create_channel(&SmallString::from_str(&format!("clone{}", order[0])))?;
        for hash in [&init, &hashes[order[1]], &hashes[order[0]], &resolution] {
            apply::apply_change(&changes, &mut *txn.write(), &mut *clone.write(), hash)?;
        }
        output::output_repository_no_pending(&repo, &changes, &txn, &clone, "", true, None, 1, 0)?;
        actual.clear();
        repo.read_file("file", &mut actual)?;
        assert_eq!(
            String::from_utf8_lossy(&actual),
            String::from_utf8_lossy(resolved),
            "resolution replayed in opposite order"
        );
    }
    Ok(())
}
