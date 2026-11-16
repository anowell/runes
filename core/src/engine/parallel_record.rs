use super::*;
use pc::working_copy::WorkingCopyRead;

#[derive(Clone)]
struct Snapshot {
    disk: WorkingCopy,
    files: Arc<BTreeMap<String, Vec<u8>>>,
}

#[cfg(test)]
mod tests;

impl WorkingCopyRead for Snapshot {
    type Error = std::io::Error;

    fn file_metadata(&self, file: &str) -> std::io::Result<InodeMetadata> {
        self.disk.file_metadata(file)
    }

    fn read_file(&self, file: &str, buffer: &mut Vec<u8>) -> std::io::Result<()> {
        match self.files.get(file) {
            Some(bytes) => buffer.extend_from_slice(bytes),
            None => self.disk.read_file(file, buffer)?,
        }
        Ok(())
    }

    fn modified_time(&self, file: &str) -> std::io::Result<std::time::SystemTime> {
        self.disk.modified_time(file)
    }

    fn file_size(&self, file: &str) -> std::io::Result<u64> {
        match self.files.get(file) {
            Some(bytes) => Ok(bytes.len() as u64),
            None => self.disk.file_size(file),
        }
    }
}

struct Prepared {
    change: Change,
    recorded: pc::record::Recorded,
    hash: Option<Hash>,
}

impl Engine {
    /// Only independent content edits can be prepared against the same graph.
    /// Preparation holds read guards; applying starts after all workers join.
    pub(super) fn record_independent(
        &self,
        txn: &Txn,
        channel: &Channel,
        groups: &[(Vec<PathBuf>, ChangeMeta)],
    ) -> Result<Option<Vec<Option<ChangeHash>>>> {
        let workers = std::thread::available_parallelism().map_or(1, |n| n.get().min(4));
        #[cfg(test)]
        let workers = match std::env::var("RUNES_TEST_RECORD_WORKERS")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
        {
            Some(0) => return Ok(None),
            Some(n) => n.min(4),
            None => workers,
        };
        self.record_independent_with_workers(txn, channel, groups, workers)
    }

    fn record_independent_with_workers(
        &self,
        txn: &Txn,
        channel: &Channel,
        groups: &[(Vec<PathBuf>, ChangeMeta)],
        workers: usize,
    ) -> Result<Option<Vec<Option<ChangeHash>>>> {
        if groups.len() < 32 {
            return Ok(None);
        }
        let mut names = Vec::new();
        let mut files = BTreeMap::new();
        let mut vertices = BTreeSet::new();
        let mut bytes = 0;
        for (paths, _) in groups {
            let [path] = paths.as_slice() else {
                return Ok(None);
            };
            let name = internal(path)?;
            let Some(vertex) = Self::file_vertex(txn, &name)? else {
                return Ok(None);
            };
            let full = self.root.join(path);
            let metadata = match fs::symlink_metadata(&full) {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(error) => return Err(error.into()),
            };
            if !vertices.insert(vertex)
                || !metadata.file_type().is_file()
                || metadata.len() > 64 * 1024 * 1024 - bytes as u64
            {
                return Ok(None);
            }
            let content = fs::read(full)?;
            bytes += content.len();
            if bytes > 64 * 1024 * 1024
                || content
                    .split(|c| *c == b'\n')
                    .any(|l| l.starts_with(b">>>>>>>"))
            {
                return Ok(None);
            }
            files.insert(name.clone(), content);
            names.push(name);
        }
        let wc = Snapshot {
            disk: WorkingCopy::from_root(&self.root),
            files: Arc::new(files),
        };
        let headers: Vec<_> = groups
            .iter()
            .map(|(_, meta)| ChangeHeader {
                message: meta.message.clone(),
                description: meta.batch.as_ref().map(|tag| format!("batch {tag}")),
                timestamp: meta.timestamp.map(timestamp).unwrap_or_else(raw::now),
                authors: meta.authors.iter().map(Author::to_pijul).collect(),
            })
            .collect();
        let prepare = |range: Range<usize>| -> Result<Vec<Option<Prepared>>> {
            range
                .map(|i| {
                    let mut builder = pc::RecordBuilder::new();
                    builder.ignore_missing = true;
                    builder.force_rediff = true;
                    e!(
                        "record",
                        builder.record(
                            txn.clone(),
                            pc::Algorithm::default(),
                            false,
                            &pc::DEFAULT_SEPARATOR,
                            channel.clone(),
                            &wc,
                            &self.changes,
                            &names[i],
                            1
                        )
                    )?;
                    let mut recorded = builder.finish();
                    let actions = std::mem::take(&mut recorded.actions)
                        .into_iter()
                        .map(|a| e!("globalize", a.globalize(&*txn.read())))
                        .collect::<Result<Vec<_>>>()?;
                    if actions.is_empty() {
                        return Ok(None);
                    }
                    let contents = std::mem::take(&mut *recorded.contents.lock());
                    let mut change = e!(
                        "make change",
                        Change::make_change(
                            &*txn.read(),
                            channel,
                            actions,
                            contents,
                            headers[i].clone(),
                            Vec::new()
                        )
                    )?;
                    depend_on_file_heads(
                        txn,
                        channel,
                        &mut change,
                        std::slice::from_ref(&names[i]),
                    )?;
                    Ok(Some(Prepared {
                        change,
                        recorded,
                        hash: None,
                    }))
                })
                .collect()
        };
        let chunk = groups.len().div_ceil(workers);
        let results = std::thread::scope(|s| {
            let handles: Vec<_> = (0..groups.len())
                .step_by(chunk)
                .map(|start| {
                    let prepare = &prepare;
                    s.spawn(move || prepare(start..(start + chunk).min(groups.len())))
                })
                .collect();
            handles.into_iter().map(|h| h.join()).collect::<Vec<_>>()
        });
        let mut prepared = Vec::with_capacity(groups.len());
        for result in results {
            prepared.extend(result.map_err(|_| Error::new("record worker panicked"))??);
        }
        // A move, name conflict or graph resolution may couple otherwise distinct
        // files. Fall back before saving anything or changing the transaction.
        if prepared.iter().flatten().any(|p| {
            !p.recorded.updatables.is_empty()
                || p.change
                    .hashed
                    .changes
                    .iter()
                    .any(|a| !matches!(a, Hunk::Edit { .. } | Hunk::Replacement { .. }))
        }) {
            return Ok(None);
        }
        let save = |items: &mut [Option<Prepared>]| -> Result<()> {
            for item in items.iter_mut().flatten() {
                item.hash = Some(e!(
                    "save change",
                    self.changes.save_change(&mut item.change, |_, _| Ok::<
                        _,
                        pc::changestore::filesystem::Error,
                    >(()))
                )?);
            }
            Ok(())
        };
        let results = std::thread::scope(|s| {
            let handles: Vec<_> = prepared
                .chunks_mut(chunk)
                .map(|items| {
                    let save = &save;
                    s.spawn(move || save(items))
                })
                .collect();
            handles.into_iter().map(|h| h.join()).collect::<Vec<_>>()
        });
        for result in results {
            result.map_err(|_| Error::new("save worker panicked"))??;
        }
        crash_point("after-save");
        for (name, content) in wc.files.iter() {
            if fs::read(self.root.join(name))? != *content {
                return Err(Error::new(format!(
                    "{name} changed while recording; no changes recorded"
                )));
            }
        }
        prepared
            .into_iter()
            .map(|item| {
                let Some(item) = item else { return Ok(None) };
                let hash = item.hash.expect("saved before applying");
                e!(
                    "apply",
                    txn.write().apply_local_change(
                        channel,
                        &item.change,
                        &hash,
                        &item.recorded.updatables
                    )
                )?;
                e!(
                    "stat cache",
                    pc::record::update_stat_cache(
                        &mut *txn.write(),
                        &item.recorded.take_stat_updates(),
                        false
                    )
                )?;
                crash_point("after-apply");
                Ok(Some(ChangeHash(hash)))
            })
            .collect::<Result<Vec<_>>>()
            .map(Some)
    }
}
