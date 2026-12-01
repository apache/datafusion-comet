// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Parquet field resolution for one group: the root schema or one struct.
//!
//! Spark's `ParquetReadSupport.clipParquetGroupFields` resolves every requested field of a group
//! on its own against the file fields of that group. A requested field that carries a Parquet
//! field id, when id matching is on, resolves by id only (`matchIdField`): a missing id is a
//! missing column, never a name match. Every other requested field resolves by name, folded with
//! `toLowerCase(Locale.ROOT)` when the read is case-insensitive. Comet resolves fields in three
//! places: the root [`schema_adapter`](super::schema_adapter), which renames file columns so
//! DataFusion's exact-name lookup finds them; the nested `Struct -> Struct` convert in
//! [`parquet_support`](super::parquet_support); and the plan-time conversion check, which
//! resolves nested fields the way that convert does. All of them select file fields through
//! [`FieldResolver`], so a change to the precedence rules reaches the root and nested fields
//! together.

use crate::parquet::parquet_support::{duplicate_parquet_field_error, field_id};
use arrow::datatypes::FieldRef;
use datafusion::common::{DataFusionError, Result as DataFusionResult};
use datafusion_comet_common::SparkError;
use std::collections::HashMap;

/// The file fields that one requested field selects, as indices in file order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Selection<'a> {
    /// Spark's `matchIdField`: id matching is on and the requested field carries an id, so it
    /// selects the file field that carries the same id and never compares names. `None` means
    /// the column is missing.
    ById(Option<usize>),
    /// Spark's `matchCaseSensitiveField` / `matchCaseInsensitiveField`: the file fields whose
    /// folded name equals the requested field's folded name.
    ByName(&'a [usize]),
}

impl Selection<'_> {
    /// The one file field this selection reads, or `None` for a missing column or an ambiguous
    /// name, which is raised elsewhere.
    fn file(self) -> Option<usize> {
        match self {
            Self::ById(file) => file,
            Self::ByName([file]) => Some(*file),
            Self::ByName(_) => None,
        }
    }
}

/// The strongest claim on one file field. Root remapping and nested conversion give a file
/// field to this claimant only. Equal-strength claims keep the earliest requested field,
/// retaining the root remap's tie order. Repeated required ids are declined during scan planning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FieldClaim {
    /// The requested field selects this file field by Parquet field id.
    IdMatch(usize),
    /// An id-bearing requested field has this file field's folded name. It must not reach this
    /// field by name when its id is missing or selects a different field. Only an id match can
    /// override this claim. The root hides it with a placeholder; nested fields read NULL.
    Shadowed,
    /// The requested field selects this file field by folded name.
    NameMatch(usize),
    /// No requested field claims this file field. The root keeps its original name.
    Unchanged,
}

impl FieldClaim {
    fn owned_by(self, requested: usize) -> bool {
        matches!(self, Self::IdMatch(owner) | Self::NameMatch(owner) if owner == requested)
    }

    fn strength(self) -> u8 {
        match self {
            Self::IdMatch(_) => 3,
            Self::Shadowed => 2,
            Self::NameMatch(_) => 1,
            Self::Unchanged => 0,
        }
    }

    fn claim(&mut self, claim: Self) {
        if claim.strength() > self.strength() {
            *self = claim;
        }
    }
}

/// Independent selections and ownership for one nested group. Keeping a losing selection
/// lets schema validation inspect its shape before the runtime replaces its value with NULL.
#[derive(Debug)]
pub(crate) struct FieldMatches {
    selected: Vec<Option<usize>>,
    /// All-id groups need no arbitration: repeated required ids are declined by scan planning,
    /// and only a name selection can lose to an id match or a shadow.
    claims: Option<Vec<FieldClaim>>,
    /// The requested fields and the file field of the first file field that two requested fields
    /// select, both quoted for the error, when the resolver fails on it. Spark clips every
    /// requested field of a group, and raises the errors that clipping raises, before it checks
    /// for this one. So the caller raises it with [`FieldMatches::check_requested_once`] after the
    /// errors that selecting and validating the fields raise.
    requested_more_than_once: Option<(String, String)>,
}

impl FieldMatches {
    /// Raise `PARQUET_FIELD_REQUESTED_MORE_THAN_ONCE` when two requested fields of the group select
    /// the same file field and the resolver was asked to fail on it.
    pub(crate) fn check_requested_once(&self) -> DataFusionResult<()> {
        match &self.requested_more_than_once {
            Some((requested_fields, parquet_field)) => Err(requested_more_than_once_error(
                requested_fields,
                parquet_field,
            )),
            None => Ok(()),
        }
    }

    /// Each independent file index paired with whether the requester owns that file field.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (Option<usize>, bool)> + '_ {
        self.selected.iter().enumerate().map(|(requested, file)| {
            (
                *file,
                file.is_some_and(|index| {
                    self.claims
                        .as_ref()
                        .is_none_or(|claims| claims[index].owned_by(requested))
                }),
            )
        })
    }

    /// Reuse the selection vector for runtime conversion, masking only the losing fields.
    pub(crate) fn into_owned(mut self) -> Vec<Option<usize>> {
        if let Some(claims) = self.claims {
            for (requested, file) in self.selected.iter_mut().enumerate() {
                if let Some(index) = *file {
                    if !claims[index].owned_by(requested) {
                        *file = None;
                    }
                }
            }
        }
        self.selected
    }
}

/// Resolves the requested fields of one group against the file fields of the same group, as
/// Spark's `clipParquetGroupFields` does. The caller folds both sides' names once (see
/// `name_fold`) and passes them in, parallel to the fields.
///
/// [`FieldResolver::select`] raises a requested id that more than one file field carries, which
/// both the root and nested fields report at once, as Spark does. It does not raise an
/// ambiguous name: the root reports one only for a column the read references, and
/// [`FieldResolver::resolve_all`] raises it for a nested field.
pub(crate) struct FieldResolver<'a> {
    requested: &'a [FieldRef],
    requested_folded: &'a [String],
    file: &'a [FieldRef],
    file_folded: &'a [String],
    case_sensitive: bool,
    /// File field indices by Parquet field id (Spark's `idToParquetFieldMap`), present only when
    /// id matching is on and some requested field carries an id (Spark's `shouldMatchById`).
    /// Spark's check also counts ids on nested fields, but only a field that carries an id itself
    /// resolves by id, so this group's own fields decide.
    file_by_id: Option<HashMap<i32, Indices>>,
    /// File field indices by folded name, grouped so a collision is seen rather than overwritten.
    /// Spark's `caseInsensitiveParquetFieldMap`, and its case-sensitive map when the fold is the
    /// identity.
    file_by_name: HashMap<&'a str, Indices>,
    /// Whether two requested fields that select one file field are an error. Spark releases
    /// with SPARK-60262 raise `PARQUET_FIELD_REQUESTED_MORE_THAN_ONCE` for it
    /// (`ParquetReadSupport.checkNoFieldRequestedMoreThanOnce`). Earlier releases read the file
    /// field for the strongest claim and give the other requested field NULL, which is what
    /// `FieldClaim` arbitrates when this is off.
    fail_on_field_requested_more_than_once: bool,
}

impl<'a> FieldResolver<'a> {
    pub(crate) fn new(
        requested: &'a [FieldRef],
        requested_folded: &'a [String],
        file: &'a [FieldRef],
        file_folded: &'a [String],
        case_sensitive: bool,
        use_field_id: bool,
        fail_on_field_requested_more_than_once: bool,
    ) -> Self {
        debug_assert_eq!(requested.len(), requested_folded.len());
        debug_assert_eq!(file.len(), file_folded.len());
        let file_by_id =
            (use_field_id && requested.iter().any(|f| field_id(f).is_some())).then(|| {
                let mut file_by_id = HashMap::with_capacity(file.len());
                for (index, field) in file.iter().enumerate() {
                    if let Some(id) = field_id(field) {
                        Indices::insert(&mut file_by_id, id, index);
                    }
                }
                file_by_id
            });
        let mut file_by_name = HashMap::with_capacity(file_folded.len());
        for (index, folded) in file_folded.iter().enumerate() {
            Indices::insert(&mut file_by_name, folded.as_str(), index);
        }
        Self {
            requested,
            requested_folded,
            file,
            file_folded,
            case_sensitive,
            file_by_id,
            file_by_name,
            fail_on_field_requested_more_than_once,
        }
    }

    pub(crate) fn requested_fields(&self) -> &'a [FieldRef] {
        self.requested
    }

    pub(crate) fn requested_folded(&self) -> &'a [String] {
        self.requested_folded
    }

    pub(crate) fn file_fields(&self) -> &'a [FieldRef] {
        self.file
    }

    pub(crate) fn file_folded(&self) -> &'a [String] {
        self.file_folded
    }

    /// Whether some requested field resolves by Parquet field id (Spark's `shouldMatchById`).
    pub(crate) fn matches_by_id(&self) -> bool {
        self.file_by_id.is_some()
    }

    /// The Parquet field id that requested field `requested` resolves by, or `None` when it
    /// resolves by name.
    pub(crate) fn requested_id(&self, requested: usize) -> Option<i32> {
        if self.matches_by_id() {
            field_id(&self.requested[requested])
        } else {
            None
        }
    }

    /// The file fields requested field `requested` selects, by id when it carries one and id
    /// matching is on, otherwise by folded name. A requested id that more than one file field
    /// carries raises Spark's `_LEGACY_ERROR_TEMP_2094`.
    pub(crate) fn select(&self, requested: usize) -> DataFusionResult<Selection<'_>> {
        let Some(id) = self.requested_id(requested) else {
            return Ok(Selection::ByName(self.name_matches(requested)));
        };
        let matches = self
            .file_by_id
            .as_ref()
            .and_then(|file_by_id| file_by_id.get(&id))
            .map_or(&[][..], Indices::as_slice);
        match matches {
            [] => Ok(Selection::ById(None)),
            [index] => Ok(Selection::ById(Some(*index))),
            _ => Err(SparkError::DuplicateFieldByFieldId {
                required_id: id,
                // Bracketed and comma-joined the way Spark's `matchIdField` renders the list, so
                // the message reads `id=1 matches [x, y]` on both sides.
                matched_fields: format!("[{}]", field_names(self.file, matches).join(", ")),
            }
            .into()),
        }
    }

    /// The file fields whose folded name equals requested field `requested`'s, even when it
    /// selects by id. The root hides these behind placeholder names so that a field `matchIdField`
    /// resolves cannot reach them by name.
    pub(crate) fn name_matches(&self, requested: usize) -> &[usize] {
        self.file_by_name
            .get(self.requested_folded[requested].as_str())
            .map_or(&[], Indices::as_slice)
    }

    /// `folded name -> file field indices` for every folded name more than one file field shares,
    /// or `None` when no names collide.
    pub(crate) fn name_collisions(&self) -> Option<HashMap<String, Vec<usize>>> {
        let collisions: HashMap<String, Vec<usize>> = self
            .file_by_name
            .iter()
            .filter_map(|(name, indices)| match indices {
                Indices::Many(all) => Some((name.to_string(), all.clone())),
                Indices::One(_) => None,
            })
            .collect();
        (!collisions.is_empty()).then_some(collisions)
    }

    /// The file field that requested field `requested` reads from, or `None` when the file holds
    /// no such field. An ambiguous selection is an error, raised before a decoder can multiply
    /// rows: see [`FieldResolver::select`] for a repeated id and [`duplicate_name_error`] for a
    /// name.
    #[cfg(test)]
    fn resolve(&self, requested: usize) -> DataFusionResult<Option<usize>> {
        self.resolve_selection(requested, self.select(requested)?)
    }

    fn resolve_selection(
        &self,
        requested: usize,
        selection: Selection<'_>,
    ) -> DataFusionResult<Option<usize>> {
        match selection {
            Selection::ById(index) => Ok(index),
            Selection::ByName([]) => Ok(None),
            Selection::ByName([index]) => Ok(Some(*index)),
            Selection::ByName(matches) => Err(duplicate_name_error(
                self.requested[requested].name(),
                self.file,
                matches,
                self.case_sensitive,
            )),
        }
    }

    /// Resolve claims in file order, with id matches ahead of shadows and name matches.
    /// Duplicate file ids are checked across the whole requested group, including unprojected
    /// root fields (#7006).
    /// Name ambiguity is left to the caller: the root checks referenced columns only, whereas
    /// nested conversion validates every requested field in [`Self::resolve_all`].
    pub(crate) fn file_claims(&self) -> DataFusionResult<Vec<FieldClaim>> {
        let mut claims = vec![FieldClaim::Unchanged; self.file.len()];
        let mut selected = Vec::new();
        for requested in 0..self.requested.len() {
            let selection = self.select(requested)?;
            self.record_claims(&mut claims, requested, selection);
            if self.fail_on_field_requested_more_than_once {
                selected.push(selection.file());
            }
        }
        if let Some((requested_fields, parquet_field)) = self.requested_more_than_once(&selected) {
            return Err(requested_more_than_once_error(
                &requested_fields,
                &parquet_field,
            ));
        }
        Ok(claims)
    }

    /// The requested fields and the file field of `PARQUET_FIELD_REQUESTED_MORE_THAN_ONCE`, both
    /// quoted, when two requested fields select the same file field and this resolver fails on
    /// it, as Spark's `checkNoFieldRequestedMoreThanOnce` does once it has clipped every requested
    /// field of the group. `selected` holds the file field each requested field reads, in request
    /// order. It names the first file field that a second requested field selects and every
    /// requested field that selects it, in request order.
    fn requested_more_than_once(&self, selected: &[Option<usize>]) -> Option<(String, String)> {
        if !self.fail_on_field_requested_more_than_once {
            return None;
        }
        let mut taken = vec![false; self.file.len()];
        for &file in selected.iter().flatten() {
            if std::mem::replace(&mut taken[file], true) {
                let requested_fields = selected
                    .iter()
                    .enumerate()
                    .filter(|(_, other)| **other == Some(file))
                    .map(|(requested, _)| quote_identifier(self.requested[requested].name()))
                    .collect::<Vec<_>>()
                    .join(", ");
                return Some((requested_fields, quote_identifier(self.file[file].name())));
            }
        }
        None
    }

    fn record_claims(&self, claims: &mut [FieldClaim], requested: usize, selection: Selection<'_>) {
        match selection {
            Selection::ById(matched) => {
                if let Some(file) = matched {
                    claims[file].claim(FieldClaim::IdMatch(requested));
                }
                for &file in self.name_matches(requested) {
                    claims[file].claim(FieldClaim::Shadowed);
                }
            }
            Selection::ByName(matches) => {
                for &file in matches {
                    claims[file].claim(FieldClaim::NameMatch(requested));
                }
            }
        }
    }

    /// Select each nested field once and record claims from that selection. Validate selections
    /// in requested order so arbitration cannot hide ambiguity or reorder selection errors.
    /// The caller can validate losing selections before masking them with [`FieldMatches::into_owned`].
    /// Defer claims until the first name selection: an all-id group has no competing claims
    /// after scan planning has excluded repeated requested ids. File-side ambiguity is still
    /// checked by every [`Self::select`] call.
    pub(crate) fn resolve_all(&self) -> DataFusionResult<FieldMatches> {
        let mut selected: Vec<Option<usize>> = Vec::with_capacity(self.requested.len());
        let mut claims = None;
        for requested in 0..self.requested.len() {
            let selection = self.select(requested)?;
            let file = self.resolve_selection(requested, selection)?;
            if matches!(selection, Selection::ByName(_)) && claims.is_none() {
                let mut group_claims = vec![FieldClaim::Unchanged; self.file.len()];
                // Earlier selections were all by id. Reuse their validated indices instead
                // of selecting them again, including the shadows a name claimant may meet.
                for (previous, &file) in selected.iter().enumerate() {
                    self.record_claims(&mut group_claims, previous, Selection::ById(file));
                }
                claims = Some(group_claims);
            }
            if let Some(claims) = &mut claims {
                self.record_claims(claims, requested, selection);
            }
            selected.push(file);
        }
        let requested_more_than_once = self.requested_more_than_once(&selected);
        Ok(FieldMatches {
            selected,
            claims,
            requested_more_than_once,
        })
    }
}

/// The error for requested field `name` when the file fields at `matches` all share its folded
/// name: Spark's `foundDuplicateFieldInCaseInsensitiveModeError` when the read is
/// case-insensitive, and Comet's duplicate field name error for a repeated exact name, where Spark
/// would read the last field of that name.
pub(crate) fn duplicate_name_error(
    name: &str,
    file: &[FieldRef],
    matches: &[usize],
    case_sensitive: bool,
) -> DataFusionError {
    if case_sensitive {
        return duplicate_parquet_field_error(name);
    }
    DataFusionError::External(Box::new(SparkError::duplicate_field_case_insensitive(
        name,
        &field_names(file, matches),
    )))
}

/// Spark's `parquetFieldRequestedMoreThanOnceError`, for parameters already quoted.
fn requested_more_than_once_error(requested_fields: &str, parquet_field: &str) -> DataFusionError {
    SparkError::ParquetFieldRequestedMoreThanOnce {
        requested_fields: requested_fields.to_string(),
        parquet_field: parquet_field.to_string(),
    }
    .into()
}

/// Quote `name` the way Spark's `toSQLId` does: in backticks, with any backtick doubled.
fn quote_identifier(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn field_names<'f>(fields: &'f [FieldRef], indices: &[usize]) -> Vec<&'f str> {
    indices
        .iter()
        .map(|&index| fields[index].name().as_str())
        .collect()
}

/// The file field indices that share one key, in file order. Almost every key is unique, so a
/// single index is kept inline, and a group allocates only when two fields collide.
#[derive(Debug)]
enum Indices {
    One(usize),
    Many(Vec<usize>),
}

impl Indices {
    fn insert<K: std::hash::Hash + Eq>(map: &mut HashMap<K, Indices>, key: K, index: usize) {
        map.entry(key)
            .and_modify(|indices| match indices {
                Indices::One(first) => *indices = Indices::Many(vec![*first, index]),
                Indices::Many(all) => all.push(index),
            })
            .or_insert(Indices::One(index));
    }

    fn as_slice(&self) -> &[usize] {
        match self {
            Indices::One(index) => std::slice::from_ref(index),
            Indices::Many(all) => all,
        }
    }
}

#[cfg(test)]
mod test {
    use super::{FieldClaim, FieldResolver, Selection};
    use crate::parquet::name_fold::fold_names;
    use arrow::datatypes::{DataType, Field, FieldRef};
    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
    use std::collections::HashMap;
    use std::sync::Arc;

    fn field(name: &str, id: Option<i32>) -> FieldRef {
        let field = Field::new(name, DataType::Int32, true);
        Arc::new(match id {
            Some(id) => field.with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                id.to_string(),
            )])),
            None => field,
        })
    }

    fn folded(fields: &[FieldRef], case_sensitive: bool) -> Vec<String> {
        let names: Vec<&str> = fields.iter().map(|f| f.name().as_str()).collect();
        fold_names(&names, case_sensitive).unwrap()
    }

    /// Run `check` against a resolver over `requested` and `file`.
    fn with_resolver<T>(
        requested: &[FieldRef],
        file: &[FieldRef],
        case_sensitive: bool,
        use_field_id: bool,
        check: impl FnOnce(&FieldResolver) -> T,
    ) -> T {
        let requested_folded = folded(requested, case_sensitive);
        let file_folded = folded(file, case_sensitive);
        check(&FieldResolver::new(
            requested,
            &requested_folded,
            file,
            &file_folded,
            case_sensitive,
            use_field_id,
            false,
        ))
    }

    /// Like `with_resolver` with id matching on, for a Spark that raises
    /// `PARQUET_FIELD_REQUESTED_MORE_THAN_ONCE` (SPARK-60262).
    fn with_strict_resolver<T>(
        requested: &[FieldRef],
        file: &[FieldRef],
        case_sensitive: bool,
        check: impl FnOnce(&FieldResolver) -> T,
    ) -> T {
        let requested_folded = folded(requested, case_sensitive);
        let file_folded = folded(file, case_sensitive);
        check(&FieldResolver::new(
            requested,
            &requested_folded,
            file,
            &file_folded,
            case_sensitive,
            true,
            true,
        ))
    }

    /// The start of the message for `requested` and `parquet`, both quoted as Spark's `toSQLId`
    /// quotes them.
    fn requested_more_than_once(requested: &str, parquet: &str) -> String {
        format!(
            "[PARQUET_FIELD_REQUESTED_MORE_THAN_ONCE] Requested fields {requested} resolve to \
             the same Parquet field {parquet}, which can be read only once."
        )
    }

    /// Both ways a group is resolved raise the same error. The root path (`file_claims`) raises
    /// it itself. The nested path (`resolve_all`) succeeds and leaves the error to its caller, so
    /// the caller can raise the errors that validating the selections raises first.
    fn assert_requested_more_than_once(resolver: &FieldResolver, requested: &str, parquet: &str) {
        let expected = requested_more_than_once(requested, parquet);
        let nested = resolver
            .resolve_all()
            .unwrap()
            .check_requested_once()
            .unwrap_err()
            .to_string();
        let root = resolver.file_claims().unwrap_err().to_string();
        assert!(nested.contains(&expected), "{nested}");
        assert_eq!(root, nested);
    }

    /// Neither way of resolving a group finds a file field requested twice.
    fn assert_no_field_requested_more_than_once(resolver: &FieldResolver) {
        assert!(resolver
            .resolve_all()
            .unwrap()
            .check_requested_once()
            .is_ok());
        assert!(resolver.file_claims().is_ok());
    }

    /// `matchIdField` selects by id even when another file field has the requested name.
    #[test]
    fn id_bearing_field_selects_by_id_over_name() {
        let requested = [field("a", Some(1))];
        let file = [field("a", Some(2)), field("b", Some(1))];
        with_resolver(&requested, &file, false, true, |resolver| {
            assert_eq!(resolver.select(0).unwrap(), Selection::ById(Some(1)));
            assert_eq!(resolver.resolve(0).unwrap(), Some(1));
            assert_eq!(resolver.name_matches(0), &[0]);
        });
    }

    /// `matchIdField` treats an id the file lacks as a missing column (Spark gives it a fake
    /// name) instead of falling back to the file field with the requested name.
    #[test]
    fn missing_id_is_a_missing_column() {
        let requested = [field("a", Some(1))];
        let file = [field("A", Some(2))];
        with_resolver(&requested, &file, false, true, |resolver| {
            assert_eq!(resolver.select(0).unwrap(), Selection::ById(None));
            assert_eq!(resolver.resolve(0).unwrap(), None);
        });
    }

    /// `shouldMatchById` only routes fields that carry an id to `matchIdField`. A field without one
    /// resolves by name even when its siblings resolve by id, and may select a file field that also
    /// carries an id.
    #[test]
    fn field_without_id_resolves_by_name_beside_id_bearing_siblings() {
        let requested = [field("a", Some(1)), field("b", None)];
        let file = [field("B", Some(5))];
        with_resolver(&requested, &file, false, true, |resolver| {
            assert_eq!(resolver.select(1).unwrap(), Selection::ByName(&[0]));
            assert_eq!(resolver.resolve(1).unwrap(), Some(0));
        });
    }

    /// With id matching off, ids on either side are ignored.
    #[test]
    fn ids_are_ignored_when_id_matching_is_off() {
        let requested = [field("a", Some(1))];
        let file = [field("x", Some(1)), field("a", Some(2))];
        with_resolver(&requested, &file, false, false, |resolver| {
            assert_eq!(resolver.select(0).unwrap(), Selection::ByName(&[1]));
        });
    }

    #[test]
    fn conflicting_claims_prefer_id_in_either_requested_order() {
        for file_name in ["A", "a"] {
            for case_sensitive in [false, true] {
                for use_field_id in [false, true] {
                    for reverse in [false, true] {
                        let mut requested = [field("x", Some(1)), field("a", None)];
                        if reverse {
                            requested.reverse();
                        }
                        let file = [field(file_name, Some(1))];
                        with_resolver(
                            &requested,
                            &file,
                            case_sensitive,
                            use_field_id,
                            |resolver| {
                                let mut expected = if use_field_id {
                                    vec![Some(0), None]
                                } else {
                                    vec![None, (!case_sensitive || file_name == "a").then_some(0)]
                                };
                                if reverse {
                                    expected.reverse();
                                }
                                assert_eq!(resolver.resolve_all().unwrap().into_owned(), expected);
                            },
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn group_claims_include_shadowing_and_unclaimed_fields() {
        let requested = [
            field("x", Some(1)),
            field("a", None),
            field("b", Some(2)),
            field("B", None),
            field("C", None),
        ];
        let file = [
            field("A", Some(1)),
            field("B", None),
            field("c", None),
            field("d", None),
        ];
        with_resolver(&requested, &file, false, true, |resolver| {
            assert_eq!(
                resolver.file_claims().unwrap(),
                vec![
                    FieldClaim::IdMatch(0),
                    FieldClaim::Shadowed,
                    FieldClaim::NameMatch(4),
                    FieldClaim::Unchanged,
                ]
            );
            assert_eq!(
                resolver.resolve_all().unwrap().into_owned(),
                vec![Some(0), None, None, None, Some(2)]
            );
        });
    }

    #[test]
    fn independent_selections_distinguish_losing_and_missing_fields() {
        let requested = [
            field("x", Some(1)),
            field("a", None),
            field("missing", Some(2)),
        ];
        let file = [field("A", Some(1))];
        with_resolver(&requested, &file, false, true, |resolver| {
            let matches = resolver.resolve_all().unwrap();
            assert_eq!(
                matches.iter().collect::<Vec<_>>(),
                vec![(Some(0), true), (Some(0), false), (None, false)]
            );
            assert_eq!(matches.into_owned(), vec![Some(0), None, None]);
        });
    }

    #[test]
    fn id_only_group_preserves_missing_fields_and_file_ambiguity() {
        let file = [
            field("y", Some(1)),
            field("x", Some(2)),
            field("m", Some(4)),
        ];
        let requested = [
            field("x", Some(1)),
            field("m", Some(3)),
            field("y", Some(2)),
        ];
        with_resolver(&requested, &file, false, true, |resolver| {
            let matches = resolver.resolve_all().unwrap();
            assert_eq!(
                matches.iter().collect::<Vec<_>>(),
                vec![(Some(0), true), (None, false), (Some(1), true)]
            );
            assert_eq!(matches.into_owned(), vec![Some(0), None, Some(1)]);
        });
        let ambiguous = [field("a", Some(1)), field("b", Some(1))];
        with_resolver(&requested, &ambiguous, false, true, |resolver| {
            assert_eq!(
                resolver.resolve_all().unwrap_err().to_string(),
                resolver.select(0).unwrap_err().to_string()
            );
        });
    }

    #[test]
    fn name_selection_after_id_prefix_preserves_independent_validation() {
        let file = [field("A", Some(1)), field("B", Some(2))];
        for reverse in [false, true] {
            let mut requested = [field("x", Some(1)), field("y", Some(2)), field("a", None)];
            let mut expected = vec![(Some(0), true), (Some(1), true), (Some(0), false)];
            if reverse {
                requested.reverse();
                expected.reverse();
            }
            with_resolver(&requested, &file, false, true, |resolver| {
                let matches = resolver.resolve_all().unwrap();
                assert_eq!(matches.iter().collect::<Vec<_>>(), expected);
                assert_eq!(
                    matches.into_owned(),
                    expected
                        .iter()
                        .map(|&(file, owns)| if owns { file } else { None })
                        .collect::<Vec<_>>()
                );
            });
        }
    }

    #[test]
    fn shadowing_respects_case_sensitivity_and_a_stronger_id_claim() {
        // A's id resolves elsewhere, but its name still shadows a name-only claimant of `a`.
        // An independent id claimant of `a` can override that shadow in either order.
        for reverse in [false, true] {
            for case_sensitive in [false, true] {
                for claim_by_id in [false, true] {
                    let mut requested = [
                        field("A", Some(1)),
                        field("a", None),
                        field("z", claim_by_id.then_some(2)),
                    ];
                    let mut expected = vec![
                        Some(1),
                        (case_sensitive && !claim_by_id).then_some(0),
                        claim_by_id.then_some(0),
                    ];
                    if reverse {
                        requested.reverse();
                        expected.reverse();
                    }
                    let file = [field("a", Some(2)), field("b", Some(1))];
                    with_resolver(&requested, &file, case_sensitive, true, |resolver| {
                        assert_eq!(resolver.resolve_all().unwrap().into_owned(), expected);
                    });
                }
            }
        }
    }

    #[test]
    fn arbitration_does_not_hide_ambiguous_name_or_reorder_errors() {
        let file = [
            field("a", Some(1)),
            field("A", Some(2)),
            field("b", Some(1)),
        ];
        for reverse in [false, true] {
            let mut requested = [field("a", None), field("x", Some(1))];
            if reverse {
                requested.reverse();
            }
            with_resolver(&requested, &file, false, true, |resolver| {
                let first_error = resolver.resolve(0).unwrap_err().to_string();
                assert_eq!(resolver.resolve_all().unwrap_err().to_string(), first_error);
            });
        }
        // Both physical fields are owned by id claimants, but the independent name selection
        // is still ambiguous. Root claims allow it so the root can defer its name check.
        let requested = [field("x", Some(1)), field("y", Some(2)), field("a", None)];
        with_resolver(&requested, &file[..2], false, true, |resolver| {
            assert_eq!(
                resolver.file_claims().unwrap(),
                vec![FieldClaim::IdMatch(0), FieldClaim::IdMatch(1)]
            );
            assert_eq!(
                resolver.resolve_all().unwrap_err().to_string(),
                resolver.resolve(2).unwrap_err().to_string()
            );
        });
    }

    /// SPARK-60262: a requested field that selects a file field by id and one that selects it by
    /// name both read it, which Spark refuses, in either request order.
    #[test]
    fn id_and_name_selecting_one_file_field_fail_in_either_request_order() {
        for file_name in ["A", "a"] {
            for reverse in [false, true] {
                let mut requested = [field("x", Some(1)), field("a", None)];
                if reverse {
                    requested.reverse();
                }
                let file = [field(file_name, Some(1))];
                with_strict_resolver(&requested, &file, false, |resolver| {
                    let names = if reverse { "`a`, `x`" } else { "`x`, `a`" };
                    assert_requested_more_than_once(resolver, names, &format!("`{file_name}`"));
                });
            }
        }
    }

    /// Case-sensitive reads conflict when the name is the file field's exact name.
    #[test]
    fn case_sensitive_name_equal_to_the_file_name_fails() {
        let requested = [field("x", Some(1)), field("A", None)];
        let file = [field("A", Some(1))];
        with_strict_resolver(&requested, &file, true, |resolver| {
            assert_requested_more_than_once(resolver, "`x`, `A`", "`A`");
        });
        // A name that differs in case selects nothing in a case-sensitive read.
        let requested = [field("x", Some(1)), field("a", None)];
        with_strict_resolver(
            &requested,
            &file,
            true,
            assert_no_field_requested_more_than_once,
        );
    }

    /// Two requested fields with one id select the same file field, with an unrelated field
    /// between them, and every requested field that selects it is named in request order.
    #[test]
    fn every_requested_field_selecting_the_file_field_is_named() {
        let file = [field("A", Some(1)), field("C", Some(4))];
        let requested = [field("x", Some(1)), field("c", None), field("y", Some(1))];
        with_strict_resolver(&requested, &file, false, |resolver| {
            assert_requested_more_than_once(resolver, "`x`, `y`", "`A`");
        });
        let requested = [field("x", Some(1)), field("y", Some(1)), field("a", None)];
        with_strict_resolver(&requested, &file, false, |resolver| {
            assert_requested_more_than_once(resolver, "`x`, `y`, `a`", "`A`");
        });
    }

    /// Requested fields that select different file fields, or none, are not a conflict. A field
    /// that only shadows a file field, because its id is missing from the file, selects nothing.
    #[test]
    fn selecting_different_or_no_file_fields_is_not_requested_more_than_once() {
        let file = [field("A", Some(1)), field("C", Some(4))];
        for requested in [
            vec![field("x", Some(1)), field("c", None)],
            vec![field("x", Some(1)), field("b", None)],
            vec![field("a", Some(7)), field("z", Some(1))],
        ] {
            with_strict_resolver(
                &requested,
                &file,
                false,
                assert_no_field_requested_more_than_once,
            );
        }
    }

    /// The names go into the message with any backtick doubled, like `toSQLId`.
    #[test]
    fn backticks_in_names_are_doubled() {
        let requested = [field("x", Some(1)), field("a`b", None)];
        let file = [field("A`B", Some(1))];
        with_strict_resolver(&requested, &file, false, |resolver| {
            assert_requested_more_than_once(resolver, "`x`, `a``b`", "`A``B`");
        });
    }

    /// Spark raises every error that clipping a requested field raises first, and only then
    /// checks for a file field requested twice.
    #[test]
    fn a_selection_error_comes_before_the_requested_more_than_once_error() {
        // `x` selects an id that two file fields carry, so its selection fails.
        let requested = [field("x", Some(1)), field("a", None)];
        let file = [field("A", Some(1)), field("B", Some(1))];
        with_strict_resolver(&requested, &file, false, |resolver| {
            for error in [
                resolver.resolve_all().unwrap_err().to_string(),
                resolver.file_claims().unwrap_err().to_string(),
            ] {
                assert!(error.contains("_LEGACY_ERROR_TEMP_2094"), "{error}");
            }
        });
        // `a` is ambiguous between two file fields, so a nested group reports that.
        let file = [field("A", Some(1)), field("a", Some(2))];
        with_strict_resolver(&requested, &file, false, |resolver| {
            let error = resolver.resolve_all().unwrap_err().to_string();
            assert!(error.contains("_LEGACY_ERROR_TEMP_2093"), "{error}");
        });
    }
}
