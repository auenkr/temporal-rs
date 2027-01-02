use super::*;
use std::collections::BTreeSet;

// Conditional results have a different projection for INSERT and UPDATE.
// Read by column name from the LWT result, never by an unfenced second read.
pub(super) struct Fields(BTreeMap<String, CqlValue>);
impl Fields {
    pub(super) fn new<'a>(names: impl Iterator<Item = &'a str>, row: Row) -> Self {
        Self(
            names
                .zip(row.columns)
                .filter_map(|(n, v)| v.map(|v| (n.to_owned(), v)))
                .collect(),
        )
    }
    pub(super) fn get(&self, n: &str) -> Option<&CqlValue> {
        self.0.get(n)
    }
    pub(super) fn number(&self, n: &str) -> i64 {
        if let Some(BigInt(i)) = self.get(n) {
            *i
        } else {
            0
        }
    }
    fn encoding(&self, n: &str) -> &str {
        if let Some(Text(s)) = self.get(&format!("{n}_encoding")) {
            s
        } else {
            ""
        }
    }
    pub(super) fn data(&self, n: &str) -> Result<DataBlob> {
        let Some(Blob(data)) = self.get(n) else {
            return Err(unavailable(format!("missing {n}")));
        };
        Ok(DataBlob::from_row(data.clone(), self.encoding(n)))
    }
    pub(super) fn state(&self) -> Result<WorkflowExecutionState> {
        state(&self.data("execution_state")?)
    }
    fn map<K: Ord>(
        &mut self,
        n: &str,
        key: fn(CqlValue) -> Result<K>,
    ) -> Result<BTreeMap<K, DataBlob>> {
        let Some(CqlValue::Map(entries)) = self.0.remove(n) else {
            return Ok(BTreeMap::new());
        };
        entries
            .into_iter()
            .map(|(k, v)| {
                let Blob(data) = v else {
                    return Err(unavailable("invalid map value"));
                };
                Ok((key(k)?, DataBlob::from_row(data, self.encoding(n))))
            })
            .collect()
    }
    fn mutable(mut self) -> Result<WorkflowMutableState> {
        let int = |v| {
            if let BigInt(i) = v {
                Ok(i)
            } else {
                Err(unavailable("invalid integer key"))
            }
        };
        let text = |v| {
            if let Text(s) = v {
                Ok(s)
            } else {
                Err(unavailable("invalid text key"))
            }
        };
        let mut out = WorkflowMutableState {
            execution_info: self.data("execution")?,
            execution_state: self.data("execution_state")?,
            next_event_id: self.number("next_event_id"),
            db_record_version: self.number("db_record_version"),
            checksum: self
                .get("checksum")
                .map(|_| self.data("checksum"))
                .transpose()?,
            activity_infos: self.map("activity_map", int)?,
            timer_infos: self.map("timer_map", text)?,
            child_execution_infos: self.map("child_executions_map", int)?,
            request_cancel_infos: self.map("request_cancel_map", int)?,
            signal_infos: self.map("signal_map", int)?,
            chasm_nodes: self
                .map("chasm_node_map", text)?
                .into_iter()
                .map(|(k, v)| {
                    (
                        k,
                        ChasmNode {
                            cassandra_blob: Some(v),
                            ..Default::default()
                        },
                    )
                })
                .collect(),
            ..Default::default()
        };
        if let Some(CqlValue::Set(ids)) = self.0.remove("signal_requested") {
            for id in ids {
                let CqlValue::Uuid(id) = id else {
                    return Err(unavailable("invalid signal ID"));
                };
                out.signal_requested_ids.push(id.to_string());
            }
        }
        if let Some(CqlValue::List(events)) = self.0.remove("buffered_events_list") {
            for event in events {
                let CqlValue::UserDefinedType { fields, .. } = event else {
                    return Err(unavailable("invalid event batch"));
                };
                let mut data = None;
                let mut encoding = None;
                for (name, v) in fields {
                    match (name.as_str(), v) {
                        ("data", Some(Blob(b))) => data = Some(b),
                        ("encoding_type", Some(Text(s))) => encoding = Some(s),
                        _ => (),
                    }
                }
                out.buffered_events.push(DataBlob::from_row(
                    data.ok_or_else(|| unavailable("missing event data"))?,
                    &encoding.ok_or_else(|| unavailable("missing event encoding"))?,
                ));
            }
        }
        Ok(out)
    }
}

impl Executions {
    pub(super) async fn current_row(
        &self,
        k: Vec<CqlValue>,
    ) -> Result<GetCurrentExecutionResponse> {
        let rows=self.0.query_unpaged(format!("SELECT current_run_id,execution_state,execution_state_encoding FROM executions WHERE {KEY}"),k).await.map_err(driver_error)?.into_rows_result().map_err(unavailable)?;
        let (run, data, encoding) = rows
            .maybe_first_row::<(Uuid, Vec<u8>, String)>()
            .map_err(unavailable)?
            .ok_or_else(missing)?;
        Ok(GetCurrentExecutionResponse {
            run_id: run.to_string(),
            execution_state: state(&DataBlob::from_row(data, &encoding))?,
        })
    }
    pub(super) async fn get(&self, r: &WorkflowKeyRequest) -> Result<GetWorkflowExecutionResponse> {
        let rows = self
            .0
            .query_unpaged(
                format!("SELECT * FROM executions WHERE {KEY}"),
                key(
                    r.shard_id,
                    &r.namespace_id,
                    &r.workflow_id,
                    namespace(&r.run_id)?,
                )?,
            )
            .await
            .map_err(driver_error)?
            .into_rows_result()
            .map_err(unavailable)?;
        let row = rows
            .maybe_first_row::<Row>()
            .map_err(unavailable)?
            .ok_or_else(missing)?;
        let state = Fields::new(rows.column_specs().iter().map(|s| s.name()), row).mutable()?;
        Ok(GetWorkflowExecutionResponse {
            db_record_version: state.db_record_version,
            state,
        })
    }
    pub(super) async fn list(
        &self,
        id: i32,
        r: &PageRequest,
    ) -> Result<ListConcreteExecutionsResponse> {
        let (result,next_page_token)=self.page("SELECT execution,execution_encoding,execution_state,execution_state_encoding,next_event_id FROM executions WHERE shard_id=? AND type=1".into(),vec![Int(id)],r.page_size,&r.next_page_token).await?;
        let rows = result.into_rows_result().map_err(unavailable)?;
        let mut states = vec![];
        for row in rows.rows::<Row>().map_err(unavailable)? {
            let f = Fields::new(
                rows.column_specs().iter().map(|s| s.name()),
                row.map_err(unavailable)?,
            );
            if matches!(f.get("execution"),Some(Blob(data)) if !data.is_empty()) {
                states.push(f.mutable()?);
            }
        }
        Ok(ListConcreteExecutionsResponse {
            states,
            next_page_token,
        })
    }
}

impl Writes {
    pub(super) fn current(
        &mut self,
        k: Vec<CqlValue>,
        run: Uuid,
        data: &DataBlob,
        last: i64,
        previous: Option<Uuid>,
        reuse: Option<i64>,
    ) -> Result<()> {
        if let Some(CqlValue::Uuid(row)) = k.get(3) {
            self.current_row = Some(*row);
        }
        self.expected_current = previous;
        let mut values = vec![CqlValue::Uuid(run)];
        values.extend(blob(data));
        values.extend([BigInt(last), Int(state(data)?.state)]);
        if let Some(old) = previous {
            values.extend(k);
            values.push(CqlValue::Uuid(old));
            let check = if let Some(v) = reuse {
                values.push(BigInt(v));
                " AND workflow_last_write_version=? AND workflow_state=3"
            } else {
                ""
            };
            self.push(format!("UPDATE executions USING TTL 0 SET current_run_id=?,execution_state=?,execution_state_encoding=?,workflow_last_write_version=?,workflow_state=? WHERE {KEY} IF current_run_id=?{check}"),values);
        } else {
            let mut args = k;
            args.extend(values);
            self.push(format!("INSERT INTO executions ({COLUMNS},current_run_id,execution_state,execution_state_encoding,workflow_last_write_version,workflow_state) VALUES ({VALUES},?,?,?,?,?) IF NOT EXISTS USING TTL 0"),args);
        }
        Ok(())
    }
    pub(super) fn insert(&mut self, id: i32, s: &WorkflowSnapshot, check: bool) -> Result<()> {
        let st = state(&s.execution_state)?;
        validate::create_state_status(st.state, st.status)?;
        let run = namespace(&s.run_id)?;
        if run == CURRENT {
            return Err(PersistenceError::InvalidArgument("reserved run ID".into()));
        }
        if check {
            self.check_new = Some(run);
        }
        if self.expected_runs.is_empty() {
            self.expected_runs
                .insert(run, (s.db_record_version.wrapping_sub(1), s.condition));
        }
        let k = key(id, &s.namespace_id, &s.workflow_id, run)?;
        let mut args = k.clone();
        args.extend(blob(&s.execution_info));
        args.extend(blob(&s.execution_state));
        args.extend([BigInt(s.next_event_id), BigInt(s.db_record_version)]);
        let checksum = if let Some(c) = &s.checksum {
            args.extend(blob(c));
            "?,?"
        } else {
            "null,null"
        };
        self.push(format!("INSERT INTO executions ({COLUMNS},execution,execution_encoding,execution_state,execution_state_encoding,next_event_id,db_record_version,checksum,checksum_encoding) VALUES ({VALUES},?,?,?,?,?,?,{checksum}) IF NOT EXISTS"),args);
        self.put(&k, "activity_map", &s.activity_infos, |i| BigInt(*i))?;
        self.put(&k, "timer_map", &s.timer_infos, |t| Text(t.clone()))?;
        self.put(&k, "child_executions_map", &s.child_execution_infos, |i| {
            BigInt(*i)
        })?;
        self.put(&k, "request_cancel_map", &s.request_cancel_infos, |i| {
            BigInt(*i)
        })?;
        self.put(&k, "signal_map", &s.signal_infos, |i| BigInt(*i))?;
        self.chasm(&k, &s.chasm_nodes)?;
        self.signals(&k, &s.signal_requested_ids, "+")?;
        self.tasks(id, &s.tasks);
        Ok(())
    }
    pub(super) fn mutate(
        &mut self,
        id: i32,
        m: &WorkflowMutation,
        session: &Session,
    ) -> Result<()> {
        let st = state(&m.execution_state)?;
        validate::update_state_status(st.state, st.status)?;
        let run = namespace(&m.run_id)?;
        if run == CURRENT {
            return Err(PersistenceError::InvalidArgument("reserved run ID".into()));
        }
        let k = key(id, &m.namespace_id, &m.workflow_id, run)?;
        let mut args = blob(&m.execution_info).to_vec();
        args.extend(blob(&m.execution_state));
        args.extend([BigInt(m.next_event_id), BigInt(m.db_record_version)]);
        let checksum = if let Some(c) = &m.checksum {
            args.extend(blob(c));
            "checksum=?,checksum_encoding=?"
        } else {
            "checksum=null,checksum_encoding=null"
        };
        args.extend_from_slice(&k);
        let prev = m.db_record_version.wrapping_sub(1);
        self.expected_runs.insert(run, (prev, m.condition));
        let (column, expected) = if m.db_record_version == 0 {
            ("next_event_id", m.condition)
        } else {
            ("db_record_version", prev)
        };
        args.push(BigInt(expected));
        self.push(format!("UPDATE executions SET execution=?,execution_encoding=?,execution_state=?,execution_state_encoding=?,next_event_id=?,db_record_version=?,{checksum} WHERE {KEY} IF {column}=?"),args);
        self.put(&k, "activity_map", &m.upsert_activity_infos, |i| BigInt(*i))?;
        self.put(&k, "timer_map", &m.upsert_timer_infos, |t| Text(t.clone()))?;
        self.put(
            &k,
            "child_executions_map",
            &m.upsert_child_execution_infos,
            |i| BigInt(*i),
        )?;
        self.put(
            &k,
            "request_cancel_map",
            &m.upsert_request_cancel_infos,
            |i| BigInt(*i),
        )?;
        self.put(&k, "signal_map", &m.upsert_signal_infos, |i| BigInt(*i))?;
        self.chasm(&k, &m.upsert_chasm_nodes)?;
        self.remove(
            &k,
            "activity_map",
            m.delete_activity_infos.iter().copied().map(BigInt),
        );
        self.remove(
            &k,
            "timer_map",
            m.delete_timer_infos.iter().cloned().map(Text),
        );
        self.remove(
            &k,
            "child_executions_map",
            m.delete_child_execution_infos.iter().copied().map(BigInt),
        );
        self.remove(
            &k,
            "request_cancel_map",
            m.delete_request_cancel_infos.iter().copied().map(BigInt),
        );
        self.remove(
            &k,
            "signal_map",
            m.delete_signal_infos.iter().copied().map(BigInt),
        );
        self.remove(
            &k,
            "chasm_node_map",
            m.delete_chasm_nodes.iter().cloned().map(Text),
        );
        self.signals(&k, &m.upsert_signal_requested_ids, "+")?;
        self.signals(&k, &m.delete_signal_requested_ids, "-")?;
        if m.clear_buffered_events {
            self.push(
                format!("UPDATE executions SET buffered_events_list=[] WHERE {KEY}"),
                k,
            );
        } else if let Some(b) = &m.new_buffered_events {
            // Cassandra rejects bind markers inside collection literals. Bind
            // the entire list of frozen serialized_event_batch values.
            let keyspace = session
                .get_keyspace()
                .ok_or_else(|| unavailable("missing Cassandra keyspace"))?;
            let event = CqlValue::UserDefinedType {
                keyspace: keyspace.to_string(),
                name: "serialized_event_batch".into(),
                fields: vec![
                    (
                        "encoding_type".into(),
                        Some(Text(b.encoding_type.as_str().into())),
                    ),
                    ("version".into(), Some(Int(0))),
                    ("data".into(), Some(Blob(b.data.clone()))),
                ],
            };
            let mut args = vec![CqlValue::List(vec![event])];
            args.extend(k);
            self.push(
                format!(
                    "UPDATE executions SET buffered_events_list=buffered_events_list+? WHERE {KEY}"
                ),
                args,
            );
        }
        self.tasks(id, &m.tasks);
        Ok(())
    }
    fn put<K>(
        &mut self,
        k: &[CqlValue],
        name: &str,
        map: &BTreeMap<K, DataBlob>,
        convert: fn(&K) -> CqlValue,
    ) -> Result<()> {
        let Some(first) = map.values().next() else {
            return Ok(());
        };
        if map.values().any(|v| v.encoding_type != first.encoding_type) {
            return Err(PersistenceError::InvalidArgument(
                "mixed Cassandra map encodings".into(),
            ));
        }
        let mut args = vec![
            CqlValue::Map(
                map.iter()
                    .map(|(id, b)| (convert(id), Blob(b.data.clone())))
                    .collect(),
            ),
            Text(first.encoding_type.as_str().into()),
        ];
        args.extend_from_slice(k);
        self.push(
            format!("UPDATE executions SET {name}={name}+?,{name}_encoding=? WHERE {KEY}"),
            args,
        );
        Ok(())
    }
    fn chasm(&mut self, k: &[CqlValue], map: &BTreeMap<String, ChasmNode>) -> Result<()> {
        let nodes = map
            .iter()
            .map(|(id, n)| {
                Ok((
                    id.clone(),
                    temporal_persistence::serialization::pack_chasm_node(n)?,
                ))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        self.put(k, "chasm_node_map", &nodes, |t| Text(t.clone()))
    }
    fn remove(&mut self, k: &[CqlValue], name: &str, keys: impl Iterator<Item = CqlValue>) {
        for id in keys {
            let mut args = vec![id];
            args.extend_from_slice(k);
            self.push(
                format!("DELETE {name}[?] FROM executions WHERE {KEY}"),
                args,
            );
        }
    }
    fn signals(&mut self, k: &[CqlValue], ids: &BTreeSet<String>, op: &str) -> Result<()> {
        if !ids.is_empty() {
            let mut args = vec![CqlValue::Set(
                ids.iter().map(|s| uuid(s)).collect::<Result<_>>()?,
            )];
            args.extend_from_slice(k);
            self.push(
                format!("UPDATE executions SET signal_requested=signal_requested{op}? WHERE {KEY}"),
                args,
            );
        }
        Ok(())
    }
}

// Full snapshots replace every collection. Binding an empty map also removes
// entries left by a previous owner without reading the old keys.
impl Writes {
    pub(super) fn replace(
        &mut self,
        id: i32,
        s: &WorkflowSnapshot,
        session: &Session,
    ) -> Result<()> {
        let row = WorkflowMutation {
            namespace_id: s.namespace_id.clone(),
            workflow_id: s.workflow_id.clone(),
            run_id: s.run_id.clone(),
            execution_info: s.execution_info.clone(),
            execution_state: s.execution_state.clone(),
            next_event_id: s.next_event_id,
            db_record_version: s.db_record_version,
            condition: s.condition,
            checksum: s.checksum.clone(),
            clear_buffered_events: true,
            ..Default::default()
        };
        self.mutate(id, &row, session)?;
        let k = key(id, &s.namespace_id, &s.workflow_id, namespace(&s.run_id)?)?;
        let mut args = Vec::new();
        fn add<K>(
            args: &mut Vec<CqlValue>,
            map: &BTreeMap<K, DataBlob>,
            key: fn(&K) -> CqlValue,
        ) -> Result<()> {
            let encoding = map
                .values()
                .next()
                .map(|b| b.encoding_type)
                .unwrap_or_default();
            if map.values().any(|b| b.encoding_type != encoding) {
                return Err(PersistenceError::InvalidArgument(
                    "mixed Cassandra map encodings".into(),
                ));
            }
            args.push(CqlValue::Map(
                map.iter()
                    .map(|(k, b)| (key(k), Blob(b.data.clone())))
                    .collect(),
            ));
            args.push(Text(encoding.as_str().into()));
            Ok(())
        }
        add(&mut args, &s.activity_infos, |n| BigInt(*n))?;
        add(&mut args, &s.timer_infos, |n| Text(n.clone()))?;
        add(&mut args, &s.child_execution_infos, |n| BigInt(*n))?;
        add(&mut args, &s.request_cancel_infos, |n| BigInt(*n))?;
        add(&mut args, &s.signal_infos, |n| BigInt(*n))?;
        let nodes = s
            .chasm_nodes
            .iter()
            .map(|(p, n)| Ok((p.clone(), serialization::pack_chasm_node(n)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        add(&mut args, &nodes, |n| Text(n.clone()))?;
        args.push(CqlValue::Set(
            s.signal_requested_ids
                .iter()
                .map(|s| uuid(s))
                .collect::<Result<_>>()?,
        ));
        args.extend(k);
        self.push(format!("UPDATE executions SET activity_map=?,activity_map_encoding=?,timer_map=?,timer_map_encoding=?,\
            child_executions_map=?,child_executions_map_encoding=?,request_cancel_map=?,request_cancel_map_encoding=?,\
            signal_map=?,signal_map_encoding=?,chasm_node_map=?,chasm_node_map_encoding=?,signal_requested=? WHERE {KEY}"),args);
        self.tasks(id, &s.tasks);
        Ok(())
    }
}
