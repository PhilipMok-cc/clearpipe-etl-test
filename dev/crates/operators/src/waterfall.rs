use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::hash::BuildHasher;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Date32Array, Date64Array, Decimal128Array, Float32Array,
    Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, LargeStringArray, RecordBatch,
    StringArray, StringBuilder, StringViewArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt16Array,
    UInt32Array, UInt64Array, UInt8Array,
};
use hashbrown::hash_table::{Entry, HashTable};
use hashbrown::DefaultHashBuilder;
use datafusion::arrow::datatypes::{Int64Type, DataType, Field, Schema, TimeUnit};

const DEFAULT_EFF_SCALE: i8 = 4;
const MAX_EFF_SCALE: i8 = 18;
const DEFAULT_SORT_SCALE: i8 = 4;
const FLOAT_SORT_SCALE: i8 = 12;
const MAX_SORT_SCALE: i8 = 18;
const WEIGHT_SCALE: i8 = 4;
const MAX_AMOUNT: i128 = 10_i128.pow(18);
const NO_PASS_TAG: u16 = u16::MAX;
const MAX_PARTS: usize = 256;
const PARALLEL_GROUP_THRESHOLD: usize = 256;
const PARALLEL_ROW_THRESHOLD: usize = 50_000;

const NS_PER_DAY: i128 = 86_400_000_000_000;
const NS_PER_SEC: i128 = 1_000_000_000;
const NS_PER_MS: i128 = 1_000_000;
const NS_PER_US: i128 = 1_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaterfallMode {
    Priority,
    ProRata,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaterfallOrderSpec {
    pub col: String,
    pub desc: bool,
}

#[derive(Debug, Clone)]
pub struct WaterfallPassSpec {
    pub name: String,
    pub mode: WaterfallMode,
    pub filter_value: Option<String>,
    pub order_by: Vec<WaterfallOrderSpec>,
    pub max_rounds: usize,
}

#[derive(Debug, Clone)]
pub struct WaterfallConfig {
    pub supply_key: String,
    pub supply_amt: String,
    pub demand_key: String,
    pub demand_amt: String,
    pub link_supply_key: String,
    pub link_demand_key: String,
    pub link_cap_col: Option<String>,
    pub link_eff_col: Option<String>,
    pub link_weight_col: Option<String>,
    pub link_pass_col: Option<String>,
    pub scale: i8,
    pub passes: Vec<WaterfallPassSpec>,
    /// Defaults to the number of CPU cores.
    pub max_threads: Option<usize>,
}

#[derive(Debug, Clone)]
pub struct WaterfallOutput {
    pub allocations: Vec<RecordBatch>,
    pub demand_residuals: Vec<RecordBatch>,
    pub supply_residuals: Vec<RecordBatch>,
    /// Links whose supply or demand key does not exist; they allocate nothing.
    pub unmatched_links: u64,
}

#[derive(Debug, Clone)]
enum SortVal {
    Num(i128),
    Str(String),
    Null,
}

impl SortVal {
    #[inline]
    fn cmp_asc(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Null, _) => Ordering::Greater,
            (_, Self::Null) => Ordering::Less,
            (Self::Num(a), Self::Num(b)) => a.cmp(b),
            (Self::Str(a), Self::Str(b)) => a.cmp(b),
            (Self::Num(a), Self::Str(b)) => a.to_string().cmp(b),
            (Self::Str(a), Self::Num(b)) => a.cmp(&b.to_string()),
        }
    }
}

struct CompiledPass {
    name: String,
    mode: WaterfallMode,
    filter_tag: Option<u16>,
    /// `(order_col_idx, desc)` indexing directly into flat columnar attr arrays.
    order_by: Vec<(usize, bool)>,
    max_rounds: usize,
}

/// Compact link record with zero heap allocations per link.
#[derive(Clone, Copy)]
struct CompactLink {
    orig_idx: u32,
    supply_idx: u32,
    demand_idx: u32,
    local_s: u32,
    local_d: u32,
    rem_cap: i128, // i128::MAX when uncapped
    eff_bp: i128,
    weight: i128, // <= 0 means use rem_demand
    pass_tag: u16,
}

/// Zero-String-allocation output row; keys are borrowed directly when building Arrow arrays.
#[derive(Clone, Copy)]
struct AllocRow {
    comp_idx: u32,
    pass_idx: u16,
    demand_idx: u32,
    supply_idx: u32,
    supply_used: i128,
    demand_covered: i128,
    eff_bp: i128,
}

#[derive(Clone, Copy)]
struct OrderColPlan {
    scale: i8,
    temporal_to_ns: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TemporalKind {
    Date32,
    Date64,
    TsSec,
    TsMs,
    TsUs,
    TsNs,
}

/// Compact 4-byte reference to either a demand key (bit 31 = 0) or a supply key (bit 31 = 1).
#[derive(Clone, Copy, PartialEq, Eq)]
struct GroupKeyRef(u32);

impl GroupKeyRef {
    const SUPPLY_BIT: u32 = 1 << 31;

    #[inline]
    fn demand(idx: u32) -> Self {
        Self(idx)
    }

    #[inline]
    fn supply(idx: u32) -> Self {
        Self(idx | Self::SUPPLY_BIT)
    }

    #[inline]
    fn is_supply(self) -> bool {
        (self.0 & Self::SUPPLY_BIT) != 0
    }

    #[inline]
    fn index(self) -> usize {
        (self.0 & !Self::SUPPLY_BIT) as usize
    }

    #[inline]
    fn as_str<'a>(self, demand_keys: &'a [Key<'_>], supply_keys: &'a [Key<'_>]) -> &'a str {
        if self.is_supply() {
            supply_keys[self.index()].as_ref()
        } else {
            demand_keys[self.index()].as_ref()
        }
    }
}

/// 20-byte group sort entry: first 16 bytes of key (compared as big-endian u128) + temporary id.
#[derive(Clone, Copy)]
struct GroupSortEntry {
    prefix: [u8; 16],
    tmp_id: u32,
}

impl GroupSortEntry {
    const ZERO: Self = Self {
        prefix: [0u8; 16],
        tmp_id: 0,
    };

    #[inline]
    fn from_key(key: &str, tmp_id: u32) -> Self {
        let bytes = key.as_bytes();
        let mut prefix = [0u8; 16];
        let n = bytes.len().min(16);
        prefix[..n].copy_from_slice(&bytes[..n]);
        Self { prefix, tmp_id }
    }

    #[inline]
    fn prefix_u128(&self) -> u128 {
        u128::from_be_bytes(self.prefix)
    }
}

/// Text keys stay in the input batches; only numbers are written out as text.
type Key<'a> = Cow<'a, str>;

struct IngestedSide<'a> {
    keys: Vec<Key<'a>>,
    orig: Vec<i128>,
    attrs: Vec<SortVal>,
}

struct LinkChunkOutput {
    links: Vec<CompactLink>,
    attrs: Vec<SortVal>,
    unmatched: u64,
}

struct UnionFind {
    parent: Vec<u32>,
}

impl UnionFind {
    fn new(n: usize) -> Self {
        Self {
            parent: (0..n as u32).collect(),
        }
    }

    #[inline]
    fn find(&mut self, mut x: u32) -> u32 {
        let mut root = x;
        while self.parent[root as usize] != root {
            root = self.parent[root as usize];
        }
        while self.parent[x as usize] != root {
            let next = self.parent[x as usize];
            self.parent[x as usize] = root;
            x = next;
        }
        root
    }

    #[inline]
    fn union(&mut self, a: u32, b: u32) {
        let ra = self.find(a);
        let rb = self.find(b);
        if ra != rb {
            self.parent[rb as usize] = ra;
        }
    }
}

/// Execute a high-throughput, exact Decimal128 multi-pass M:N Waterfall allocation:
/// - Flat columnar attribute storage (zero per-row `HashMap` allocations).
/// - Automatic Union-Find connected-component partitioning into CSR-packed disjoint groups.
/// - Safe multi-core parallel execution across independent groups via `std::thread::scope`.
/// - Supports ordered multi-pass `priority` (greedy waterfall) and `pro_rata` (iterative water-filling
///   with exact Largest-Remainder rounding), per-link caps, and asymmetric haircut/FX conversion.
/// - Guarantees exact fixed-point conservation (`used + remaining == orig`, `covered + remaining == orig`).
pub fn execute_waterfall(
    supply_batches: &[RecordBatch],
    demand_batches: &[RecordBatch],
    link_batches: &[RecordBatch],
    cfg: &WaterfallConfig,
) -> Result<WaterfallOutput> {
    if cfg.scale < 0 || cfg.scale > 9 {
        bail!("waterfall scale must be in 0..=9, got {}", cfg.scale);
    }

    // 0. Compile passes: deduplicate `order_by` columns & intern `filter_value` tags to `u16`.
    let raw_passes: Vec<WaterfallPassSpec> = if cfg.passes.is_empty() {
        vec![WaterfallPassSpec {
            name: "default_priority".to_string(),
            mode: WaterfallMode::Priority,
            filter_value: None,
            order_by: Vec::new(),
            max_rounds: 32,
        }]
    } else {
        cfg.passes.clone()
    };

    let mut order_cols: Vec<String> = Vec::new();
    let mut order_col_map: HashMap<String, usize> = HashMap::new();
    let mut tag_map: HashMap<String, u16> = HashMap::new();
    let mut compiled_passes: Vec<CompiledPass> = Vec::with_capacity(raw_passes.len());

    for p in &raw_passes {
        let mut compiled_order = Vec::with_capacity(p.order_by.len());
        for o in &p.order_by {
            let idx = if let Some(&existing) = order_col_map.get(&o.col) {
                existing
            } else {
                let next = order_cols.len();
                order_cols.push(o.col.clone());
                order_col_map.insert(o.col.clone(), next);
                next
            };
            compiled_order.push((idx, o.desc));
        }
        let filter_tag = p.filter_value.as_ref().map(|fv| {
            if let Some(&tid) = tag_map.get(fv) {
                tid
            } else {
                let tid = tag_map.len() as u16;
                tag_map.insert(fv.clone(), tid);
                tid
            }
        });
        compiled_passes.push(CompiledPass {
            name: p.name.clone(),
            mode: p.mode,
            filter_tag,
            order_by: compiled_order,
            max_rounds: p.max_rounds.max(1),
        });
    }
    let num_order_cols = order_cols.len();

    // A configured column that does not exist would silently drop a cap, a haircut or an ordering.
    for (what, name) in [
        ("link_cap_col", &cfg.link_cap_col),
        ("link_eff_col", &cfg.link_eff_col),
        ("link_weight_col", &cfg.link_weight_col),
        ("link_pass_col", &cfg.link_pass_col),
    ] {
        if let (Some(col), Some(b)) = (name, link_batches.first()) {
            if b.column_by_name(col).is_none() {
                bail!("waterfall links have no column '{col}' (configured as {what})");
            }
        }
    }
    let order_plans = plan_order_columns(&order_cols, supply_batches, demand_batches, link_batches)?;
    if cfg.link_pass_col.is_none() {
        if let Some(p) = raw_passes.iter().find(|p| p.filter_value.is_some()) {
            bail!("waterfall pass '{}' has filter_value but link_pass_col is not set", p.name);
        }
    }

    // Use the schema of the first batch even if it has 0 rows so empty runs keep the output type.
    let eff_scale: i8 = match (&cfg.link_eff_col, link_batches.first()) {
        (Some(col), Some(b)) => match b.schema().field_with_name(col) {
            Ok(field) => match field.data_type() {
                DataType::Decimal128(_, s) => {
                    if *s > MAX_EFF_SCALE {
                        bail!(
                            "waterfall link_eff_col '{col}' has decimal scale {s}, which exceeds maximum {MAX_EFF_SCALE}; \
                             apply ROUND_HALF_UP({col}, {MAX_EFF_SCALE}) and cast to decimal(20, {MAX_EFF_SCALE}) or smaller first"
                        );
                    }
                    (*s).max(DEFAULT_EFF_SCALE)
                }
                _ => DEFAULT_EFF_SCALE,
            },
            Err(_) => DEFAULT_EFF_SCALE,
        },
        _ => DEFAULT_EFF_SCALE,
    };
    let eff_denom = pow10(eff_scale as u32)?;
    let max_eff = eff_denom
        .checked_mul(10)
        .context("waterfall efficiency scale overflow")?;

    let max_threads = cfg
        .max_threads
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, |n| n.get()))
        .max(1);
    let est_s: usize = supply_batches.iter().map(|b| b.num_rows()).sum();
    let est_d: usize = demand_batches.iter().map(|b| b.num_rows()).sum();
    let est_l: usize = link_batches.iter().map(|b| b.num_rows()).sum();
    let total_input_rows = est_s + est_d + est_l;
    let allow_parallel = max_threads > 1 && total_input_rows >= PARALLEL_ROW_THRESHOLD;

    // 1 & 2. Ingest Supply and Demand (in parallel on two threads for large inputs) & build indexes.
    let (supply_side, demand_side) = if allow_parallel && est_s > 0 && est_d > 0 {
        let (s_res, d_res) = std::thread::scope(|scope| {
            let h_d = scope.spawn(|| {
                ingest_side(
                    demand_batches,
                    "demand",
                    &cfg.demand_key,
                    &cfg.demand_amt,
                    cfg.scale,
                    &order_cols,
                    &order_plans,
                )
            });
            let s_res = ingest_side(
                supply_batches,
                "supply",
                &cfg.supply_key,
                &cfg.supply_amt,
                cfg.scale,
                &order_cols,
                &order_plans,
            );
            (s_res, h_d.join().unwrap())
        });
        (s_res?, d_res?)
    } else {
        let s = ingest_side(
            supply_batches,
            "supply",
            &cfg.supply_key,
            &cfg.supply_amt,
            cfg.scale,
            &order_cols,
            &order_plans,
        )?;
        let d = ingest_side(
            demand_batches,
            "demand",
            &cfg.demand_key,
            &cfg.demand_amt,
            cfg.scale,
            &order_cols,
            &order_plans,
        )?;
        (s, d)
    };

    let IngestedSide {
        keys: supply_keys,
        orig: supply_orig,
        attrs: supply_attrs,
    } = supply_side;
    let IngestedSide {
        keys: demand_keys,
        orig: demand_orig,
        attrs: demand_attrs,
    } = demand_side;

    let n_s = supply_keys.len();
    let n_d = demand_keys.len();
    check_node_count(n_s, n_d)?;

    let (supply_index, demand_index) = if allow_parallel && n_s > 0 && n_d > 0 {
        let (s_idx_res, d_idx_res) = std::thread::scope(|scope| {
            let h_d = scope.spawn(|| build_key_index(&demand_keys, "demand"));
            let s_res = build_key_index(&supply_keys, "supply");
            (s_res, h_d.join().unwrap())
        });
        (s_idx_res?, d_idx_res?)
    } else {
        let s_idx = build_key_index(&supply_keys, "supply")?;
        let d_idx = build_key_index(&demand_keys, "demand")?;
        (s_idx, d_idx)
    };

    // 3. Ingest Links (split by row ranges across threads; joined in original order).
    let link_has_order = num_order_cols > 0
        && link_batches
            .iter()
            .any(|b| order_cols.iter().any(|c| b.column_by_name(c).is_some()));

    let mut batch_off: Vec<usize> = Vec::with_capacity(link_batches.len() + 1);
    batch_off.push(0);
    for b in link_batches {
        batch_off.push(batch_off.last().copied().unwrap() + b.num_rows());
    }

    let link_threads = if allow_parallel && est_l >= 1024 {
        max_threads.min(est_l)
    } else {
        1
    };

    let (mut raw_links, link_attrs, unmatched_links) = if link_threads <= 1 {
        let chunk = ingest_link_range(
            link_batches,
            &batch_off,
            0,
            est_l,
            &supply_keys,
            &demand_keys,
            &supply_index,
            &demand_index,
            &tag_map,
            &order_cols,
            &order_plans,
            link_has_order,
            eff_scale,
            eff_denom,
            max_eff,
            cfg,
        )?;
        (chunk.links, chunk.attrs, chunk.unmatched)
    } else {
        let chunk_size = (est_l + link_threads - 1) / link_threads;
        let mut ranges: Vec<(usize, usize)> = Vec::with_capacity(link_threads);
        let mut start = 0usize;
        while start < est_l {
            let end = (start + chunk_size).min(est_l);
            ranges.push((start, end));
            start = end;
        }
        let mut chunk_results: Vec<Option<Result<LinkChunkOutput>>> =
            (0..ranges.len()).map(|_| None).collect();

        let batch_off_ref = &batch_off;
        let supply_keys_ref = &supply_keys;
        let demand_keys_ref = &demand_keys;
        let supply_index_ref = &supply_index;
        let demand_index_ref = &demand_index;
        let tag_map_ref = &tag_map;
        let order_cols_ref = &order_cols;
        let order_plans_ref = &order_plans;

        std::thread::scope(|scope| {
            let mut pairs = ranges.iter().copied().zip(chunk_results.iter_mut());
            let first = pairs.next();
            for ((g_lo, g_hi), slot) in pairs {
                scope.spawn(move || {
                    *slot = Some(ingest_link_range(
                        link_batches,
                        batch_off_ref,
                        g_lo,
                        g_hi,
                        supply_keys_ref,
                        demand_keys_ref,
                        supply_index_ref,
                        demand_index_ref,
                        tag_map_ref,
                        order_cols_ref,
                        order_plans_ref,
                        link_has_order,
                        eff_scale,
                        eff_denom,
                        max_eff,
                        cfg,
                    ));
                });
            }
            if let Some(((g_lo, g_hi), slot)) = first {
                *slot = Some(ingest_link_range(
                    link_batches,
                    batch_off_ref,
                    g_lo,
                    g_hi,
                    supply_keys_ref,
                    demand_keys_ref,
                    supply_index_ref,
                    demand_index_ref,
                    tag_map_ref,
                    order_cols_ref,
                    order_plans_ref,
                    link_has_order,
                    eff_scale,
                    eff_denom,
                    max_eff,
                    cfg,
                ));
            }
        });

        let mut chunks: Vec<LinkChunkOutput> = Vec::with_capacity(chunk_results.len());
        let mut total_links = 0usize;
        let mut total_attrs = 0usize;
        let mut total_unmatched = 0u64;
        for slot in chunk_results {
            let c = slot.unwrap()?;
            total_links += c.links.len();
            total_attrs += c.attrs.len();
            total_unmatched += c.unmatched;
            chunks.push(c);
        }
        let mut links = Vec::with_capacity(total_links);
        let mut attrs = Vec::with_capacity(total_attrs);
        for mut c in chunks {
            links.append(&mut c.links);
            attrs.append(&mut c.attrs);
        }
        (links, attrs, total_unmatched)
    };

    for (idx, l) in raw_links.iter_mut().enumerate() {
        l.orig_idx = idx as u32;
    }

    // Release lookup HashMaps early before heavy group packing.
    drop(supply_index);
    drop(demand_index);

    // 4. Connected Components via Union-Find -> Dense CSR Group Partitioning (zero HashMaps!).
    let total_nodes = n_s + n_d;
    let mut uf = UnionFind::new(total_nodes);
    for l in &raw_links {
        uf.union(l.supply_idx, (n_s as u32) + l.demand_idx);
    }

    let sort_threads = if allow_parallel { max_threads } else { 1 };
    let Groups { of_supply: s_comp, of_demand: d_comp, names: group_key_refs } =
        find_groups(uf, &supply_keys, &demand_keys, sort_threads);
    let num_groups = group_key_refs.len();
    let mut s_counts: Vec<usize> = vec![0; num_groups];
    let mut d_counts: Vec<usize> = vec![0; num_groups];
    let mut l_counts: Vec<usize> = vec![0; num_groups];
    s_comp.iter().for_each(|g| s_counts[*g as usize] += 1);
    d_comp.iter().for_each(|g| d_counts[*g as usize] += 1);
    for l in &raw_links {
        let g = s_comp[l.supply_idx as usize];
        l_counts[g as usize] += 1;
    }

    let s_off = build_prefix_offsets(&s_counts);
    let d_off = build_prefix_offsets(&d_counts);
    let l_off = build_prefix_offsets(&l_counts);
    drop(s_counts);
    drop(d_counts);
    drop(l_counts);

    // Pack supplies & demands into contiguous group-ordered buffers (`s_rem_flat`, `d_rem_flat`).
    let mut s_cursor = s_off[..num_groups].to_vec();
    let mut s_global_to_local: Vec<u32> = vec![0; n_s];
    let mut s_flat_to_global: Vec<u32> = vec![0; n_s];
    let mut s_rem_flat: Vec<i128> = vec![0; n_s];
    for i in 0..n_s {
        let g = s_comp[i] as usize;
        let pos = s_cursor[g];
        s_cursor[g] += 1;
        s_global_to_local[i] = (pos - s_off[g]) as u32;
        s_flat_to_global[pos] = i as u32;
        s_rem_flat[pos] = supply_orig[i];
    }
    drop(s_cursor);

    let mut d_cursor = d_off[..num_groups].to_vec();
    let mut d_global_to_local: Vec<u32> = vec![0; n_d];
    let mut d_flat_to_global: Vec<u32> = vec![0; n_d];
    let mut d_rem_flat: Vec<i128> = vec![0; n_d];
    for j in 0..n_d {
        let g = d_comp[j] as usize;
        let pos = d_cursor[g];
        d_cursor[g] += 1;
        d_global_to_local[j] = (pos - d_off[g]) as u32;
        d_flat_to_global[pos] = j as u32;
        d_rem_flat[pos] = demand_orig[j];
    }
    drop(d_cursor);
    drop(d_comp);

    let mut l_cursor = l_off[..num_groups].to_vec();
    let mut links_flat: Vec<CompactLink> = vec![
        CompactLink {
            orig_idx: 0,
            supply_idx: 0,
            demand_idx: 0,
            local_s: 0,
            local_d: 0,
            rem_cap: 0,
            eff_bp: 0,
            weight: 0,
            pass_tag: NO_PASS_TAG,
        };
        raw_links.len()
    ];
    for mut l in raw_links {
        let g = s_comp[l.supply_idx as usize] as usize;
        l.local_s = s_global_to_local[l.supply_idx as usize];
        l.local_d = d_global_to_local[l.demand_idx as usize];
        let pos = l_cursor[g];
        l_cursor[g] += 1;
        links_flat[pos] = l;
    }
    drop(l_cursor);
    drop(s_comp);
    drop(s_global_to_local);
    drop(d_global_to_local);

    // 5. Execute independent groups in parallel using safe disjoint mutable slices (`std::thread::scope`).
    let num_threads = if allow_parallel && num_groups >= PARALLEL_GROUP_THRESHOLD {
        max_threads.min(num_groups)
    } else {
        1
    };

    let ctx = SolveReadCtx {
        supply_keys: &supply_keys,
        demand_keys: &demand_keys,
        num_order_cols,
        supply_attrs: &supply_attrs,
        demand_attrs: &demand_attrs,
        link_attrs: &link_attrs,
        passes: &compiled_passes,
        eff_denom,
    };

    let alloc_rows: Vec<AllocRow> = if num_threads <= 1 {
        let mut out = Vec::with_capacity(links_flat.len());
        solve_group_range(
            0,
            num_groups,
            &s_off,
            &d_off,
            &l_off,
            &mut s_rem_flat,
            &mut d_rem_flat,
            &mut links_flat,
            &ctx,
            &mut out,
        )?;
        out
    } else {
        let groups_per_chunk = (num_groups + num_threads - 1) / num_threads;
        let mut ranges: Vec<(usize, usize)> = Vec::with_capacity(num_threads);
        let mut g_start = 0;
        while g_start < num_groups {
            let g_end = (g_start + groups_per_chunk).min(num_groups);
            ranges.push((g_start, g_end));
            g_start = g_end;
        }

        // Split flat mutable buffers into 100% disjoint per-thread slices (zero unsafe, zero locks!).
        let mut s_slices: Vec<&mut [i128]> = Vec::with_capacity(ranges.len());
        let mut d_slices: Vec<&mut [i128]> = Vec::with_capacity(ranges.len());
        let mut l_slices: Vec<&mut [CompactLink]> = Vec::with_capacity(ranges.len());
        let mut s_tail = s_rem_flat.as_mut_slice();
        let mut d_tail = d_rem_flat.as_mut_slice();
        let mut l_tail = links_flat.as_mut_slice();
        for &(gs, ge) in &ranges {
            let s_len = s_off[ge] - s_off[gs];
            let d_len = d_off[ge] - d_off[gs];
            let l_len = l_off[ge] - l_off[gs];
            let (sh, st) = s_tail.split_at_mut(s_len);
            let (dh, dt) = d_tail.split_at_mut(d_len);
            let (lh, lt) = l_tail.split_at_mut(l_len);
            s_slices.push(sh);
            d_slices.push(dh);
            l_slices.push(lh);
            s_tail = st;
            d_tail = dt;
            l_tail = lt;
        }

        let mut chunk_outputs: Vec<Result<Vec<AllocRow>>> =
            (0..ranges.len()).map(|_| Ok(Vec::new())).collect();
        std::thread::scope(|scope| {
            for ((((gs, ge), s_sl), (d_sl, l_sl)), out_res) in ranges
                .iter()
                .copied()
                .zip(s_slices.into_iter())
                .zip(d_slices.into_iter().zip(l_slices.into_iter()))
                .zip(chunk_outputs.iter_mut())
            {
                let s_off_ref = &s_off;
                let d_off_ref = &d_off;
                let l_off_ref = &l_off;
                let ctx_ref = &ctx;
                scope.spawn(move || {
                    let mut out_vec = Vec::with_capacity(l_sl.len());
                    *out_res = solve_group_range(
                        gs,
                        ge,
                        s_off_ref,
                        d_off_ref,
                        l_off_ref,
                        s_sl,
                        d_sl,
                        l_sl,
                        ctx_ref,
                        &mut out_vec,
                    )
                    .map(|()| out_vec);
                });
            }
        });

        let mut parts = Vec::with_capacity(chunk_outputs.len());
        for part in chunk_outputs {
            parts.push(part?);
        }
        let total_allocs: usize = parts.iter().map(|v| v.len()).sum();
        let mut merged = Vec::with_capacity(total_allocs);
        for mut part in parts {
            merged.append(&mut part);
        }
        merged
    };

    // Drop solve-only buffers before building Arrow output batches.
    drop(links_flat);
    drop(l_off);
    drop(supply_attrs);
    drop(demand_attrs);
    drop(link_attrs);

    // 6. Build the three output Arrow RecordBatches (in parallel on scoped threads when enabled).
    let (alloc_batch, demand_res_batch, supply_res_batch) = if allow_parallel && max_threads >= 3 {
        let (a_res, d_res, s_res) = std::thread::scope(|scope| {
            let h_d = scope.spawn(|| {
                build_demand_residuals_batch(
                    &demand_keys,
                    &demand_orig,
                    &d_rem_flat,
                    &d_off,
                    &d_flat_to_global,
                    &group_key_refs,
                    &supply_keys,
                    cfg,
                )
            });
            let h_s = scope.spawn(|| {
                build_supply_residuals_batch(
                    &supply_keys,
                    &supply_orig,
                    &s_rem_flat,
                    &s_off,
                    &s_flat_to_global,
                    &group_key_refs,
                    &demand_keys,
                    cfg,
                )
            });
            let a = build_allocations_batch(
                &alloc_rows,
                &group_key_refs,
                &compiled_passes,
                &demand_keys,
                &supply_keys,
                eff_scale,
                cfg,
            );
            (a, h_d.join().unwrap(), h_s.join().unwrap())
        });
        (a_res?, d_res?, s_res?)
    } else if allow_parallel && max_threads == 2 {
        let (a_res, d_res, s_res) = std::thread::scope(|scope| {
            let h_d = scope.spawn(|| {
                build_demand_residuals_batch(
                    &demand_keys,
                    &demand_orig,
                    &d_rem_flat,
                    &d_off,
                    &d_flat_to_global,
                    &group_key_refs,
                    &supply_keys,
                    cfg,
                )
            });
            let s = build_supply_residuals_batch(
                &supply_keys,
                &supply_orig,
                &s_rem_flat,
                &s_off,
                &s_flat_to_global,
                &group_key_refs,
                &demand_keys,
                cfg,
            );
            let a = build_allocations_batch(
                &alloc_rows,
                &group_key_refs,
                &compiled_passes,
                &demand_keys,
                &supply_keys,
                eff_scale,
                cfg,
            );
            (a, h_d.join().unwrap(), s)
        });
        (a_res?, d_res?, s_res?)
    } else {
        let alloc_batch = build_allocations_batch(
            &alloc_rows,
            &group_key_refs,
            &compiled_passes,
            &demand_keys,
            &supply_keys,
            eff_scale,
            cfg,
        )?;
        let demand_res_batch = build_demand_residuals_batch(
            &demand_keys,
            &demand_orig,
            &d_rem_flat,
            &d_off,
            &d_flat_to_global,
            &group_key_refs,
            &supply_keys,
            cfg,
        )?;
        let supply_res_batch = build_supply_residuals_batch(
            &supply_keys,
            &supply_orig,
            &s_rem_flat,
            &s_off,
            &s_flat_to_global,
            &group_key_refs,
            &demand_keys,
            cfg,
        )?;
        (alloc_batch, demand_res_batch, supply_res_batch)
    };

    Ok(WaterfallOutput {
        allocations: vec![alloc_batch],
        demand_residuals: vec![demand_res_batch],
        supply_residuals: vec![supply_res_batch],
        unmatched_links,
    })
}

fn plan_order_columns(
    order_cols: &[String],
    supply_batches: &[RecordBatch],
    demand_batches: &[RecordBatch],
    link_batches: &[RecordBatch],
) -> Result<Vec<OrderColPlan>> {
    let mut plans = Vec::with_capacity(order_cols.len());
    for col in order_cols {
        let mut found = false;
        let mut max_scale: i8 = DEFAULT_SORT_SCALE;
        let mut has_float = false;
        let mut first_temporal: Option<TemporalKind> = None;
        let mut temporal_to_ns = false;

        for side in [supply_batches, demand_batches, link_batches] {
            for b in side {
                if let Ok(field) = b.schema().field_with_name(col) {
                    found = true;
                    let dt = field.data_type();
                    match dt {
                        DataType::Decimal128(_, s) => {
                            if *s > max_scale {
                                max_scale = *s;
                            }
                        }
                        DataType::Float32 | DataType::Float64 => {
                            has_float = true;
                        }
                        DataType::Null
                        | DataType::Int8
                        | DataType::Int16
                        | DataType::Int32
                        | DataType::Int64
                        | DataType::UInt8
                        | DataType::UInt16
                        | DataType::UInt32
                        | DataType::UInt64
                        | DataType::Boolean
                        | DataType::Utf8
                        | DataType::LargeUtf8
                        | DataType::Utf8View => {}
                        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => {
                            let kind = match dt {
                                DataType::Date32 => TemporalKind::Date32,
                                DataType::Date64 => TemporalKind::Date64,
                                DataType::Timestamp(TimeUnit::Second, _) => TemporalKind::TsSec,
                                DataType::Timestamp(TimeUnit::Millisecond, _) => TemporalKind::TsMs,
                                DataType::Timestamp(TimeUnit::Microsecond, _) => TemporalKind::TsUs,
                                DataType::Timestamp(TimeUnit::Nanosecond, _) => TemporalKind::TsNs,
                                _ => unreachable!(),
                            };
                            match first_temporal {
                                None => first_temporal = Some(kind),
                                Some(prev) if prev != kind => temporal_to_ns = true,
                                Some(_) => {}
                            }
                        }
                        other => {
                            bail!(
                                "waterfall order_by column '{col}' has unsupported type {other:?}"
                            );
                        }
                    }
                }
            }
        }
        if !found {
            bail!("waterfall order_by column '{col}' is not in supply, demand or links");
        }
        if has_float && max_scale < FLOAT_SORT_SCALE {
            max_scale = FLOAT_SORT_SCALE;
        }
        if max_scale > MAX_SORT_SCALE {
            max_scale = MAX_SORT_SCALE;
        }
        plans.push(OrderColPlan {
            scale: max_scale,
            temporal_to_ns,
        });
    }
    Ok(plans)
}

#[allow(clippy::too_many_arguments)]
fn ingest_side<'a>(
    batches: &'a [RecordBatch],
    side_name: &str,
    key_col_name: &str,
    amt_col_name: &str,
    scale: i8,
    order_cols: &[String],
    order_plans: &[OrderColPlan],
) -> Result<IngestedSide<'a>> {
    let est: usize = batches.iter().map(|b| b.num_rows()).sum();
    let num_order_cols = order_cols.len();
    let has_order = num_order_cols > 0
        && batches
            .iter()
            .any(|b| order_cols.iter().any(|c| b.column_by_name(c).is_some()));

    let mut keys: Vec<Key<'a>> = Vec::with_capacity(est);
    let mut orig: Vec<i128> = Vec::with_capacity(est);
    let mut attrs: Vec<SortVal> = if has_order {
        Vec::with_capacity(est * num_order_cols)
    } else {
        Vec::new()
    };

    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let key_col = batch.column_by_name(key_col_name).with_context(|| {
            format!("waterfall {side_name} missing key column '{key_col_name}'")
        })?;
        let amt_col = batch.column_by_name(amt_col_name).with_context(|| {
            format!("waterfall {side_name} missing amount column '{amt_col_name}'")
        })?;
        let ord_refs: Vec<Option<&ArrayRef>> = if has_order {
            order_cols.iter().map(|c| batch.column_by_name(c)).collect()
        } else {
            Vec::new()
        };
        let key_utf8 = key_col.as_any().downcast_ref::<StringArray>();

        for row in 0..batch.num_rows() {
            let key = match key_utf8 {
                Some(a) if !a.is_null(row) => Cow::Borrowed(a.value(row)),
                Some(_) => Cow::Borrowed(""),
                None => Cow::Owned(read_string_cell(key_col, row).unwrap_or_default()),
            };
            if key.is_empty() {
                bail!("waterfall {side_name} has empty/null key at row {row}");
            }
            let amt = read_scaled_i128(amt_col, row, scale)
                .with_context(|| format!("invalid {side_name} amount for '{key}'"))?
                .unwrap_or(0);
            if amt < 0 {
                bail!("waterfall {side_name} '{key}' has negative amount");
            }
            // The outputs are decimal(18, scale).
            if amt >= MAX_AMOUNT {
                bail!("waterfall {side_name} '{key}': the amount does not fit decimal(18, {scale}); set a smaller 'scale'");
            }
            keys.push(key);
            orig.push(amt);
            if has_order {
                for (ci, col_opt) in ord_refs.iter().enumerate() {
                    attrs.push(match col_opt {
                        Some(c) => read_sort_val(&order_cols[ci], c, row, order_plans[ci])?,
                        None => SortVal::Null,
                    });
                }
            }
        }
    }

    Ok(IngestedSide { keys, orig, attrs })
}

/// Finds the row of a key. Only row numbers are stored, so it takes about 6 bytes for each key.
struct KeyIndex {
    rows: HashTable<u32>,
    hasher: DefaultHashBuilder,
}

impl KeyIndex {
    fn get(&self, keys: &[Key<'_>], key: &str) -> Option<u32> {
        self.rows.find(self.hasher.hash_one(key), |&i| keys[i as usize] == key).copied()
    }
}

fn build_key_index(keys: &[Key<'_>], side_name: &str) -> Result<KeyIndex> {
    let hasher = DefaultHashBuilder::default();
    let hash = |i: &u32| hasher.hash_one(keys[*i as usize].as_ref());
    let mut rows = HashTable::with_capacity(keys.len());
    for (idx, k) in keys.iter().enumerate() {
        match rows.entry(hasher.hash_one(k.as_ref()), |&i: &u32| keys[i as usize] == *k, hash) {
            Entry::Occupied(_) => bail!("duplicate {side_name} key '{k}' in waterfall input"),
            Entry::Vacant(v) => v.insert(idx as u32),
        };
    }
    Ok(KeyIndex { rows, hasher })
}

/// Which group each supply and demand belongs to. Groups are numbered in the order of their names.
struct Groups {
    of_supply: Vec<u32>,
    of_demand: Vec<u32>,
    names: Vec<GroupKeyRef>,
}

fn find_groups(mut uf: UnionFind, supply_keys: &[Key<'_>], demand_keys: &[Key<'_>], threads: usize) -> Groups {
    let (n_s, n_d) = (supply_keys.len(), demand_keys.len());
    // Assign temporary component IDs in `0..num_groups` and track each group's min key index.
    let mut root_to_tmp: Vec<u32> = vec![u32::MAX; n_s + n_d];
    let mut tmp_key_ref: Vec<GroupKeyRef> = Vec::new();

    for i in 0..n_s {
        let r = uf.find(i as u32) as usize;
        if root_to_tmp[r] == u32::MAX {
            let next = tmp_key_ref.len() as u32;
            root_to_tmp[r] = next;
            tmp_key_ref.push(GroupKeyRef::supply(i as u32));
        } else {
            let cid = root_to_tmp[r] as usize;
            let cur_si = tmp_key_ref[cid].index();
            if supply_keys[i] < supply_keys[cur_si] {
                tmp_key_ref[cid] = GroupKeyRef::supply(i as u32);
            }
        }
    }
    for j in 0..n_d {
        let r = uf.find((n_s + j) as u32) as usize;
        if root_to_tmp[r] == u32::MAX {
            let next = tmp_key_ref.len() as u32;
            root_to_tmp[r] = next;
            tmp_key_ref.push(GroupKeyRef::demand(j as u32));
        } else {
            let cid = root_to_tmp[r] as usize;
            let cur = tmp_key_ref[cid];
            if cur.is_supply() || demand_keys[j] < demand_keys[cur.index()] {
                tmp_key_ref[cid] = GroupKeyRef::demand(j as u32);
            }
        }
    }

    let num_groups = tmp_key_ref.len();
    let sort_threads = if num_groups >= 1024 {
        threads.min(num_groups)
    } else {
        1
    };
    let (tmp_to_final, group_key_refs) =
        sort_groups(&tmp_key_ref, demand_keys, supply_keys, sort_threads);
    drop(tmp_key_ref);

    let mut s_comp: Vec<u32> = vec![0; n_s];
    let mut d_comp: Vec<u32> = vec![0; n_d];

    for i in 0..n_s {
        let g = tmp_to_final[root_to_tmp[uf.find(i as u32) as usize] as usize];
        s_comp[i] = g;
    }
    for j in 0..n_d {
        let g = tmp_to_final[root_to_tmp[uf.find((n_s + j) as u32) as usize] as usize];
        d_comp[j] = g;
    }
    Groups { of_supply: s_comp, of_demand: d_comp, names: group_key_refs }
}

/// Divides an allocation that does not fit in memory into parts with whole groups. Only the keys of
/// supply and demand, and one number for each link, are held.
pub struct WaterfallPlanner<'a> {
    supply_keys: Vec<Key<'a>>,
    demand_keys: Vec<Key<'a>>,
    supply_index: KeyIndex,
    demand_index: KeyIndex,
    uf: UnionFind,
    links: Vec<u32>,
    threads: usize,
}

/// The part of each row, in the order of the rows. The parts follow the order of the groups, so the
/// results of the parts, one after another, are the result of the whole.
#[derive(Debug)]
pub struct WaterfallParts {
    pub count: usize,
    pub supply: Vec<u32>,
    pub demand: Vec<u32>,
    /// `u32::MAX`: the supply or demand of this link does not exist.
    pub links: Vec<u32>,
    pub unmatched_links: u64,
    /// The largest part, in the unit of the costs.
    pub largest: usize,
}

impl<'a> WaterfallPlanner<'a> {
    pub fn new(supply: &'a [RecordBatch], demand: &'a [RecordBatch], cfg: &WaterfallConfig) -> Result<Self> {
        let supply_keys = read_keys(supply, "supply", &cfg.supply_key)?;
        let demand_keys = read_keys(demand, "demand", &cfg.demand_key)?;
        check_node_count(supply_keys.len(), demand_keys.len())?;
        let (supply_index, demand_index) = std::thread::scope(|scope| {
            let d = scope.spawn(|| build_key_index(&demand_keys, "demand"));
            (build_key_index(&supply_keys, "supply"), d.join().unwrap())
        });
        Ok(Self {
            supply_index: supply_index?,
            demand_index: demand_index?,
            uf: UnionFind::new(supply_keys.len() + demand_keys.len()),
            supply_keys,
            demand_keys,
            links: Vec::new(),
            threads: cfg.max_threads.unwrap_or(1).max(1),
        })
    }

    /// Links are added in their order.
    pub fn add_links(&mut self, batch: &RecordBatch, cfg: &WaterfallConfig) -> Result<()> {
        let column = |name: &str, what: &str| {
            batch.column_by_name(name).with_context(|| format!("waterfall links missing {what} key '{name}'"))
        };
        let (sk, dk) = (column(&cfg.link_supply_key, "supply")?, column(&cfg.link_demand_key, "demand")?);
        for row in 0..batch.num_rows() {
            let s = read_key(sk, row);
            let d = read_key(dk, row);
            let found = self.supply_index.get(&self.supply_keys, &s).zip(self.demand_index.get(&self.demand_keys, &d));
            if let Some((s, d)) = found {
                self.uf.union(s, self.supply_keys.len() as u32 + d);
            }
            self.links.push(found.map_or(u32::MAX, |(s, _)| s));
        }
        Ok(())
    }

    /// Parts that cost at most `most`, or a single group that costs more.
    pub fn divide(self, supply_cost: usize, demand_cost: usize, link_cost: usize, most: usize) -> WaterfallParts {
        let Self { supply_keys, demand_keys, supply_index, demand_index, uf, mut links, threads } = self;
        drop((supply_index, demand_index));
        let Groups { of_supply: mut supply, of_demand: mut demand, names } =
            find_groups(uf, &supply_keys, &demand_keys, threads);
        let mut cost = vec![0usize; names.len()];
        supply.iter().for_each(|g| cost[*g as usize] += supply_cost);
        demand.iter().for_each(|g| cost[*g as usize] += demand_cost);
        links.iter().filter(|s| **s != u32::MAX).for_each(|s| cost[supply[*s as usize] as usize] += link_cost);
        // Each part has a file of its own while the rows are divided.
        let most = most.max(cost.iter().sum::<usize>() / MAX_PARTS + 1);

        let (mut part, mut held, mut largest) = (0u32, 0usize, 0usize);
        let mut part_of: Vec<u32> = Vec::with_capacity(cost.len());
        for c in &cost {
            if held > 0 && held + c > most {
                (part, held) = (part + 1, 0);
            }
            held += c;
            largest = largest.max(held);
            part_of.push(part);
        }
        supply.iter_mut().chain(&mut demand).for_each(|g| *g = part_of[*g as usize]);
        let mut unmatched_links = 0;
        for s in &mut links {
            match *s {
                u32::MAX => unmatched_links += 1,
                at => *s = supply[at as usize],
            }
        }
        WaterfallParts { count: part as usize + 1, supply, demand, links, unmatched_links, largest }
    }
}

/// Number the allocations of a later part after those before it.
pub fn continue_alloc_seq(batch: &RecordBatch, after: i64) -> Result<RecordBatch> {
    let at = batch.schema().index_of("alloc_seq")?;
    let seq = batch.column(at).as_any().downcast_ref::<Int64Array>().context("alloc_seq is not int64")?;
    let mut columns = batch.columns().to_vec();
    columns[at] = Arc::new(seq.unary::<_, Int64Type>(|n| n + after));
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

fn check_node_count(supplies: usize, demands: usize) -> Result<()> {
    let most = GroupKeyRef::SUPPLY_BIT as usize;
    if supplies >= most || demands >= most || supplies + demands >= u32::MAX as usize {
        bail!("waterfall input exceeds maximum supported node count");
    }
    Ok(())
}

fn read_key(col: &ArrayRef, row: usize) -> Key<'_> {
    match col.as_any().downcast_ref::<StringArray>() {
        Some(a) if !a.is_null(row) => Cow::Borrowed(a.value(row)),
        Some(_) => Cow::Borrowed(""),
        None => Cow::Owned(read_string_cell(col, row).unwrap_or_default()),
    }
}

fn read_keys<'a>(batches: &'a [RecordBatch], side_name: &str, name: &str) -> Result<Vec<Key<'a>>> {
    let mut keys = Vec::with_capacity(batches.iter().map(|b| b.num_rows()).sum());
    for b in batches.iter().filter(|b| b.num_rows() > 0) {
        let col = b.column_by_name(name).with_context(|| format!("waterfall {side_name} missing key column '{name}'"))?;
        for row in 0..b.num_rows() {
            let key = read_key(col, row);
            if key.is_empty() {
                bail!("waterfall {side_name} has empty/null key at row {row}");
            }
            keys.push(key);
        }
    }
    Ok(keys)
}

#[allow(clippy::too_many_arguments)]
fn ingest_link_range(
    link_batches: &[RecordBatch],
    batch_off: &[usize],
    g_lo: usize,
    g_hi: usize,
    supply_keys: &[Key<'_>],
    demand_keys: &[Key<'_>],
    supply_index: &KeyIndex,
    demand_index: &KeyIndex,
    tag_map: &HashMap<String, u16>,
    order_cols: &[String],
    order_plans: &[OrderColPlan],
    link_has_order: bool,
    eff_scale: i8,
    eff_denom: i128,
    max_eff: i128,
    cfg: &WaterfallConfig,
) -> Result<LinkChunkOutput> {
    let range_len = g_hi.saturating_sub(g_lo);
    let num_order_cols = order_cols.len();
    let mut links = Vec::with_capacity(range_len);
    let mut attrs = if link_has_order {
        Vec::with_capacity(range_len * num_order_cols)
    } else {
        Vec::new()
    };
    let mut unmatched = 0u64;

    if range_len == 0 {
        return Ok(LinkChunkOutput {
            links,
            attrs,
            unmatched,
        });
    }

    let first_b = batch_off.partition_point(|&end| end <= g_lo).saturating_sub(1);
    for b in first_b..link_batches.len() {
        let b_start = batch_off[b];
        if b_start >= g_hi {
            break;
        }
        let batch = &link_batches[b];
        let b_rows = batch.num_rows();
        if b_rows == 0 {
            continue;
        }
        let row_lo = g_lo.saturating_sub(b_start);
        let row_hi = (g_hi - b_start).min(b_rows);
        if row_lo >= row_hi {
            continue;
        }

        let sk_col = batch.column_by_name(&cfg.link_supply_key).with_context(|| {
            format!(
                "waterfall links missing supply key '{}'",
                cfg.link_supply_key
            )
        })?;
        let dk_col = batch.column_by_name(&cfg.link_demand_key).with_context(|| {
            format!(
                "waterfall links missing demand key '{}'",
                cfg.link_demand_key
            )
        })?;
        let cap_col = cfg
            .link_cap_col
            .as_ref()
            .and_then(|c| batch.column_by_name(c));
        let eff_col = cfg
            .link_eff_col
            .as_ref()
            .and_then(|c| batch.column_by_name(c));
        let weight_col = cfg
            .link_weight_col
            .as_ref()
            .and_then(|c| batch.column_by_name(c));
        let pass_col = cfg
            .link_pass_col
            .as_ref()
            .and_then(|c| batch.column_by_name(c));
        let ord_refs: Vec<Option<&ArrayRef>> = if link_has_order {
            order_cols.iter().map(|c| batch.column_by_name(c)).collect()
        } else {
            Vec::new()
        };

        // Fast-path downcast when key columns are Utf8 (avoids per-row String allocation during lookup!).
        let sk_utf8 = sk_col.as_any().downcast_ref::<StringArray>();
        let dk_utf8 = dk_col.as_any().downcast_ref::<StringArray>();
        let pass_utf8 = pass_col.and_then(|c| c.as_any().downcast_ref::<StringArray>());

        for row in row_lo..row_hi {
            let s_idx = match sk_utf8 {
                Some(a) if !a.is_null(row) => match supply_index.get(supply_keys, a.value(row)) {
                    Some(i) => i,
                    None => {
                        unmatched += 1;
                        continue;
                    }
                },
                _ => {
                    let sk = read_string_cell(sk_col, row).unwrap_or_default();
                    match supply_index.get(supply_keys, sk.as_str()) {
                        Some(i) => i,
                        None => {
                            unmatched += 1;
                            continue;
                        }
                    }
                }
            };
            let d_idx = match dk_utf8 {
                Some(a) if !a.is_null(row) => match demand_index.get(demand_keys, a.value(row)) {
                    Some(i) => i,
                    None => {
                        unmatched += 1;
                        continue;
                    }
                },
                _ => {
                    let dk = read_string_cell(dk_col, row).unwrap_or_default();
                    match demand_index.get(demand_keys, dk.as_str()) {
                        Some(i) => i,
                        None => {
                            unmatched += 1;
                            continue;
                        }
                    }
                }
            };
            let rem_cap = match cap_col {
                Some(c) => read_scaled_i128(c, row, cfg.scale)?.unwrap_or(i128::MAX),
                None => i128::MAX,
            };
            let eff_bp = match eff_col {
                Some(c) => read_scaled_i128(c, row, eff_scale)?.unwrap_or(eff_denom),
                None => eff_denom,
            };
            if eff_bp < 0 || eff_bp > max_eff {
                bail!(
                    "waterfall link ({} -> {}) has out-of-range efficiency",
                    supply_keys[s_idx as usize],
                    demand_keys[d_idx as usize]
                );
            }
            let weight = match weight_col {
                Some(c) => read_scaled_i128(c, row, WEIGHT_SCALE)?.unwrap_or(0),
                None => 0,
            };
            let pass_tag = match pass_utf8 {
                Some(a) if !a.is_null(row) => {
                    tag_map.get(a.value(row)).copied().unwrap_or(NO_PASS_TAG)
                }
                _ => pass_col
                    .and_then(|c| read_string_cell(c, row))
                    .and_then(|s| tag_map.get(s.as_str()).copied())
                    .unwrap_or(NO_PASS_TAG),
            };
            links.push(CompactLink {
                orig_idx: 0,
                supply_idx: s_idx,
                demand_idx: d_idx,
                local_s: 0,
                local_d: 0,
                rem_cap,
                eff_bp,
                weight,
                pass_tag,
            });
            if link_has_order {
                for (ci, col_opt) in ord_refs.iter().enumerate() {
                    attrs.push(match col_opt {
                        Some(c) => read_sort_val(&order_cols[ci], c, row, order_plans[ci])?,
                        None => SortVal::Null,
                    });
                }
            }
        }
    }

    Ok(LinkChunkOutput {
        links,
        attrs,
        unmatched,
    })
}

fn merge_split<F>(
    a: &[GroupSortEntry],
    b: &[GroupSortEntry],
    k: usize,
    cmp: &F,
) -> (usize, usize)
where
    F: Fn(&GroupSortEntry, &GroupSortEntry) -> Ordering,
{
    let m = a.len();
    let n = b.len();
    let mut lo = k.saturating_sub(n);
    let mut hi = k.min(m);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let j = k - mid;
        if cmp(&a[mid], &b[j - 1]) == Ordering::Less {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    (lo, k - lo)
}

fn merge_seq<F>(
    a: &[GroupSortEntry],
    b: &[GroupSortEntry],
    dst: &mut [GroupSortEntry],
    cmp: &F,
) where
    F: Fn(&GroupSortEntry, &GroupSortEntry) -> Ordering,
{
    if b.is_empty() {
        dst.copy_from_slice(a);
        return;
    }
    if a.is_empty() {
        dst.copy_from_slice(b);
        return;
    }
    let mut i = 0;
    let mut j = 0;
    let mut out = 0;
    while i < a.len() && j < b.len() {
        if cmp(&a[i], &b[j]) != Ordering::Greater {
            dst[out] = a[i];
            i += 1;
        } else {
            dst[out] = b[j];
            j += 1;
        }
        out += 1;
    }
    if i < a.len() {
        dst[out..].copy_from_slice(&a[i..]);
    } else if j < b.len() {
        dst[out..].copy_from_slice(&b[j..]);
    }
}

fn sort_groups(
    tmp_key_ref: &[GroupKeyRef],
    demand_keys: &[Key<'_>],
    supply_keys: &[Key<'_>],
    sort_threads: usize,
) -> (Vec<u32>, Vec<GroupKeyRef>) {
    let num_groups = tmp_key_ref.len();
    if num_groups == 0 {
        return (Vec::new(), Vec::new());
    }

    let cmp = |a: &GroupSortEntry, b: &GroupSortEntry| -> Ordering {
        a.prefix_u128()
            .cmp(&b.prefix_u128())
            .then_with(|| {
                let ka = tmp_key_ref[a.tmp_id as usize].as_str(demand_keys, supply_keys);
                let kb = tmp_key_ref[b.tmp_id as usize].as_str(demand_keys, supply_keys);
                ka.cmp(kb)
            })
            .then_with(|| a.tmp_id.cmp(&b.tmp_id))
    };

    let mut entries = vec![GroupSortEntry::ZERO; num_groups];

    let sorted: Vec<GroupSortEntry> = if sort_threads <= 1 {
        for (tmp_id, entry) in entries.iter_mut().enumerate() {
            let key = tmp_key_ref[tmp_id].as_str(demand_keys, supply_keys);
            *entry = GroupSortEntry::from_key(key, tmp_id as u32);
        }
        entries.sort_unstable_by(cmp);
        entries
    } else {
        let num_chunks = sort_threads.min(num_groups);
        let mut runs: Vec<usize> = Vec::with_capacity(num_chunks + 1);
        runs.push(0);
        for c in 1..=num_chunks {
            runs.push((c * num_groups) / num_chunks);
        }

        // Phase 1: Fill prefixes and sort equal chunks in parallel.
        let cmp_ref = &cmp;
        std::thread::scope(|scope| {
            let mut rest = entries.as_mut_slice();
            let mut chunks: Vec<(usize, &mut [GroupSortEntry])> = Vec::with_capacity(num_chunks);
            for c in 0..num_chunks {
                let len = runs[c + 1] - runs[c];
                let (head, tail) = rest.split_at_mut(len);
                chunks.push((runs[c], head));
                rest = tail;
            }
            let mut chunks_iter = chunks.into_iter();
            let first = chunks_iter.next();
            for (start, slice) in chunks_iter {
                scope.spawn(move || {
                    for (off, entry) in slice.iter_mut().enumerate() {
                        let tid = start + off;
                        let key = tmp_key_ref[tid].as_str(demand_keys, supply_keys);
                        *entry = GroupSortEntry::from_key(key, tid as u32);
                    }
                    slice.sort_unstable_by(cmp_ref);
                });
            }
            if let Some((start, slice)) = first {
                for (off, entry) in slice.iter_mut().enumerate() {
                    let tid = start + off;
                    let key = tmp_key_ref[tid].as_str(demand_keys, supply_keys);
                    *entry = GroupSortEntry::from_key(key, tid as u32);
                }
                slice.sort_unstable_by(cmp_ref);
            }
        });

        // Phase 2: Merge sorted runs in parallel using ping-pong scratch buffer.
        let mut scratch = vec![GroupSortEntry::ZERO; num_groups];
        let mut src_is_entries = true;

        while runs.len() > 2 {
            let num_runs = runs.len() - 1;
            let num_jobs = (num_runs + 1) / 2;
            let sub_per_job = (sort_threads / num_jobs).max(1);

            let (src, dst): (&[GroupSortEntry], &mut [GroupSortEntry]) = if src_is_entries {
                (&entries, &mut scratch)
            } else {
                (&scratch, &mut entries)
            };

            let mut tasks: Vec<(&[GroupSortEntry], &[GroupSortEntry], &mut [GroupSortEntry])> =
                Vec::with_capacity(num_jobs * sub_per_job);
            let mut dst_rest = dst;
            let mut next_runs: Vec<usize> = Vec::with_capacity(num_jobs + 1);
            next_runs.push(0);

            let mut r = 0;
            while r < num_runs {
                if r + 1 < num_runs {
                    let a = &src[runs[r]..runs[r + 1]];
                    let b = &src[runs[r + 1]..runs[r + 2]];
                    let total = a.len() + b.len();
                    let (job_dst, tail) = dst_rest.split_at_mut(total);
                    dst_rest = tail;
                    next_runs.push(runs[r + 2]);

                    let eff_sub = sub_per_job.min(total / 512).max(1);
                    if eff_sub == 1 {
                        tasks.push((a, b, job_dst));
                    } else {
                        let mut prev_a = 0usize;
                        let mut prev_b = 0usize;
                        let mut prev_k = 0usize;
                        let mut sub_dst_rest = job_dst;
                        for s in 1..=eff_sub {
                            let k = (s * total) / eff_sub;
                            let (cur_a, cur_b) = if s == eff_sub {
                                (a.len(), b.len())
                            } else {
                                merge_split(a, b, k, &cmp)
                            };
                            let sub_len = k - prev_k;
                            let (sub_dst, sub_tail) = sub_dst_rest.split_at_mut(sub_len);
                            sub_dst_rest = sub_tail;
                            tasks.push((&a[prev_a..cur_a], &b[prev_b..cur_b], sub_dst));
                            prev_a = cur_a;
                            prev_b = cur_b;
                            prev_k = k;
                        }
                    }
                    r += 2;
                } else {
                    let a = &src[runs[r]..runs[r + 1]];
                    let total = a.len();
                    let (job_dst, tail) = dst_rest.split_at_mut(total);
                    dst_rest = tail;
                    next_runs.push(runs[r + 1]);
                    tasks.push((a, &[], job_dst));
                    r += 1;
                }
            }

            std::thread::scope(|scope| {
                let mut tasks_iter = tasks.into_iter();
                let first = tasks_iter.next();
                for (a, b, out) in tasks_iter {
                    scope.spawn(move || {
                        merge_seq(a, b, out, cmp_ref);
                    });
                }
                if let Some((a, b, out)) = first {
                    merge_seq(a, b, out, cmp_ref);
                }
            });

            runs = next_runs;
            src_is_entries = !src_is_entries;
        }

        if src_is_entries {
            drop(scratch);
            entries
        } else {
            drop(entries);
            scratch
        }
    };

    let mut tmp_to_final: Vec<u32> = vec![0; num_groups];
    let mut group_key_refs: Vec<GroupKeyRef> = Vec::with_capacity(num_groups);
    for (final_idx, entry) in sorted.iter().enumerate() {
        let tid = entry.tmp_id as usize;
        tmp_to_final[tid] = final_idx as u32;
        group_key_refs.push(tmp_key_ref[tid]);
    }
    (tmp_to_final, group_key_refs)
}

struct SolveReadCtx<'a> {
    supply_keys: &'a [Key<'a>],
    demand_keys: &'a [Key<'a>],
    num_order_cols: usize,
    supply_attrs: &'a [SortVal],
    demand_attrs: &'a [SortVal],
    link_attrs: &'a [SortVal],
    passes: &'a [CompiledPass],
    eff_denom: i128,
}

#[allow(clippy::too_many_arguments)]
fn solve_group_range(
    g_start: usize,
    g_end: usize,
    s_off: &[usize],
    d_off: &[usize],
    l_off: &[usize],
    s_rem_chunk: &mut [i128],
    d_rem_chunk: &mut [i128],
    links_chunk: &mut [CompactLink],
    ctx: &SolveReadCtx<'_>,
    out: &mut Vec<AllocRow>,
) -> Result<()> {
    let base_s = s_off[g_start];
    let base_d = d_off[g_start];
    let base_l = l_off[g_start];

    // Reused scratch buffers across all groups processed by this thread (zero hot-loop heap churn!).
    let mut pass_idxs: Vec<usize> = Vec::with_capacity(16);
    let mut active_buf: Vec<(usize, i128)> = Vec::with_capacity(16);
    let mut shares_buf: Vec<(usize, i128, i128)> = Vec::with_capacity(16);
    let mut rem_order_buf: Vec<usize> = Vec::with_capacity(16);
    let mut acc_buf: Vec<(i128, i128)> = Vec::with_capacity(16);

    for g in g_start..g_end {
        let l_lo = l_off[g] - base_l;
        let l_hi = l_off[g + 1] - base_l;
        if l_lo == l_hi {
            continue;
        }
        let s_lo = s_off[g] - base_s;
        let s_hi = s_off[g + 1] - base_s;
        let d_lo = d_off[g] - base_d;
        let d_hi = d_off[g + 1] - base_d;

        let s_rem = &mut s_rem_chunk[s_lo..s_hi];
        let d_rem = &mut d_rem_chunk[d_lo..d_hi];
        let g_links = &mut links_chunk[l_lo..l_hi];

        for (pass_idx, pass) in ctx.passes.iter().enumerate() {
            pass_idxs.clear();
            for (li, l) in g_links.iter().enumerate() {
                let matched = match pass.filter_tag {
                    Some(ft) => l.pass_tag == ft,
                    None => true,
                };
                if matched {
                    pass_idxs.push(li);
                }
            }
            if pass_idxs.is_empty() {
                continue;
            }

            match pass.mode {
                WaterfallMode::Priority => {
                    pass_idxs.sort_by(|&a, &b| {
                        compare_compact_links(&g_links[a], &g_links[b], &pass.order_by, ctx)
                    });
                    for &li in &pass_idxs {
                        let l = &mut g_links[li];
                        let ls = l.local_s as usize;
                        let ld = l.local_d as usize;
                        let (s_used, d_cov) =
                            consume_pair(s_rem[ls], d_rem[ld], l.rem_cap, l.eff_bp, ctx.eff_denom, true)?;
                        if s_used > 0 || d_cov > 0 {
                            s_rem[ls] -= s_used;
                            d_rem[ld] -= d_cov;
                            if l.rem_cap != i128::MAX {
                                l.rem_cap -= d_cov;
                            }
                            out.push(AllocRow {
                                comp_idx: g as u32,
                                pass_idx: pass_idx as u16,
                                demand_idx: l.demand_idx,
                                supply_idx: l.supply_idx,
                                supply_used: s_used,
                                demand_covered: d_cov,
                                eff_bp: l.eff_bp,
                            });
                        }
                    }
                }
                WaterfallMode::ProRata => {
                    // Sort pass links by (supply_key ASC, demand_key ASC, orig_idx ASC) so each
                    // supply's links form a contiguous run with zero HashMap allocation!
                    pass_idxs.sort_by(|&a, &b| {
                        let la = &g_links[a];
                        let lb = &g_links[b];
                        ctx.supply_keys[la.supply_idx as usize]
                            .cmp(&ctx.supply_keys[lb.supply_idx as usize])
                            .then_with(|| {
                                ctx.demand_keys[la.demand_idx as usize]
                                    .cmp(&ctx.demand_keys[lb.demand_idx as usize])
                            })
                            .then_with(|| la.orig_idx.cmp(&lb.orig_idx))
                    });

                    let mut pos = 0;
                    while pos < pass_idxs.len() {
                        let cur_ls = g_links[pass_idxs[pos]].local_s as usize;
                        let run_start = pos;
                        pos += 1;
                        while pos < pass_idxs.len()
                            && (g_links[pass_idxs[pos]].local_s as usize) == cur_ls
                        {
                            pos += 1;
                        }
                        let run = &pass_idxs[run_start..pos];
                        acc_buf.clear();
                        acc_buf.resize(run.len(), (0i128, 0i128));

                        for _round in 0..pass.max_rounds {
                            let avail_s = s_rem[cur_ls];
                            if avail_s <= 0 {
                                break;
                            }
                            active_buf.clear();
                            let mut total_w: i128 = 0;
                            for (ri, &li) in run.iter().enumerate() {
                                let l = &g_links[li];
                                let dr = d_rem[l.local_d as usize];
                                if dr <= 0 || l.rem_cap <= 0 || l.eff_bp <= 0 {
                                    continue;
                                }
                                let w = if l.weight > 0 { l.weight } else { dr };
                                total_w += w;
                                active_buf.push((ri, w));
                            }
                            if active_buf.is_empty() || total_w <= 0 {
                                break;
                            }

                            shares_buf.clear();
                            let mut sum_floor: i128 = 0;
                            for &(ri, w) in &active_buf {
                                let num = avail_s.checked_mul(w).ok_or_else(|| {
                                    anyhow::anyhow!(
                                        "waterfall pro_rata overflow multiplying supply ({avail_s}) by weight ({w})"
                                    )
                                })?;
                                let fl = num / total_w;
                                let rm = num % total_w;
                                sum_floor += fl;
                                shares_buf.push((ri, fl, rm));
                            }
                            let leftover = (avail_s - sum_floor) as usize;
                            if leftover > 0 {
                                rem_order_buf.clear();
                                rem_order_buf.extend(0..shares_buf.len());
                                rem_order_buf.sort_by(|&a, &b| {
                                    shares_buf[b]
                                        .2
                                        .cmp(&shares_buf[a].2)
                                        .then_with(|| shares_buf[a].0.cmp(&shares_buf[b].0))
                                });
                                for &idx_in_shares in rem_order_buf.iter().take(leftover) {
                                    shares_buf[idx_in_shares].1 += 1;
                                }
                            }

                            let mut round_spent: i128 = 0;
                            for &(ri, share_s, _) in &shares_buf {
                                if share_s <= 0 {
                                    continue;
                                }
                                let l = &mut g_links[run[ri]];
                                let ld = l.local_d as usize;
                                let usable_s = share_s.min(s_rem[cur_ls]);
                                // In pro_rata, usable_s is only one round's share, not the whole
                                // supply balance, so do not force-exhaust sub-unit dust across rounds.
                                let (s_used, d_cov) =
                                    consume_pair(usable_s, d_rem[ld], l.rem_cap, l.eff_bp, ctx.eff_denom, false)?;
                                if s_used > 0 || d_cov > 0 {
                                    s_rem[cur_ls] -= s_used;
                                    d_rem[ld] -= d_cov;
                                    if l.rem_cap != i128::MAX {
                                        l.rem_cap -= d_cov;
                                    }
                                    round_spent += s_used;
                                    acc_buf[ri].0 += s_used;
                                    acc_buf[ri].1 += d_cov;
                                }
                            }
                            if round_spent == 0 {
                                break;
                            }
                        }

                        for (ri, &(s_used, d_cov)) in acc_buf.iter().enumerate() {
                            if s_used > 0 || d_cov > 0 {
                                let l = &g_links[run[ri]];
                                out.push(AllocRow {
                                    comp_idx: g as u32,
                                    pass_idx: pass_idx as u16,
                                    demand_idx: l.demand_idx,
                                    supply_idx: l.supply_idx,
                                    supply_used: s_used,
                                    demand_covered: d_cov,
                                    eff_bp: l.eff_bp,
                                });
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

fn build_prefix_offsets(counts: &[usize]) -> Vec<usize> {
    let mut off = Vec::with_capacity(counts.len() + 1);
    let mut acc = 0usize;
    off.push(0);
    for &c in counts {
        acc += c;
        off.push(acc);
    }
    off
}

#[inline]
fn consume_pair(
    avail_s: i128,
    rem_d: i128,
    rem_cap: i128,
    eff_bp: i128,
    eff_denom: i128,
    exhaust_supply: bool,
) -> Result<(i128, i128)> {
    if avail_s <= 0 || rem_d <= 0 || rem_cap <= 0 || eff_bp <= 0 {
        return Ok((0, 0));
    }
    let max_cov_from_s = if eff_bp == eff_denom {
        avail_s
    } else {
        avail_s.checked_mul(eff_bp).ok_or_else(|| {
            anyhow::anyhow!(
                "waterfall overflow multiplying supply ({avail_s}) by efficiency ({eff_bp}); \
                 reduce scale or efficiency decimal places"
            )
        })? / eff_denom
    };
    let demand_cov = rem_d.min(rem_cap).min(max_cov_from_s);
    if demand_cov <= 0 {
        return Ok((0, 0));
    }
    let supply_used = if eff_bp == eff_denom {
        demand_cov
    } else if exhaust_supply && demand_cov == max_cov_from_s {
        // Supply is the binding limit; consume it fully so sub-unit dust cannot leak to later links.
        avail_s
    } else {
        let num = demand_cov
            .checked_mul(eff_denom)
            .and_then(|v| v.checked_add(eff_bp - 1))
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "waterfall overflow computing supply used for demand ({demand_cov}) at efficiency scale ({eff_denom}); \
                     reduce scale or efficiency decimal places"
                )
            })?;
        (num / eff_bp).min(avail_s)
    };
    Ok((supply_used, demand_cov))
}

#[inline]
fn resolve_sort_val<'a>(l: &CompactLink, col_idx: usize, ctx: &'a SolveReadCtx<'a>) -> &'a SortVal {
    static NULL_VAL: SortVal = SortVal::Null;
    let k = ctx.num_order_cols;
    if !ctx.link_attrs.is_empty() {
        let v = &ctx.link_attrs[l.orig_idx as usize * k + col_idx];
        if !matches!(v, SortVal::Null) {
            return v;
        }
    }
    if !ctx.demand_attrs.is_empty() {
        let v = &ctx.demand_attrs[l.demand_idx as usize * k + col_idx];
        if !matches!(v, SortVal::Null) {
            return v;
        }
    }
    if !ctx.supply_attrs.is_empty() {
        let v = &ctx.supply_attrs[l.supply_idx as usize * k + col_idx];
        if !matches!(v, SortVal::Null) {
            return v;
        }
    }
    &NULL_VAL
}

#[inline]
fn compare_compact_links(
    a: &CompactLink,
    b: &CompactLink,
    order_by: &[(usize, bool)],
    ctx: &SolveReadCtx<'_>,
) -> Ordering {
    for &(col_idx, desc) in order_by {
        let va = resolve_sort_val(a, col_idx, ctx);
        let vb = resolve_sort_val(b, col_idx, ctx);
        let ord = va.cmp_asc(vb);
        let ord = if desc { ord.reverse() } else { ord };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    ctx.demand_keys[a.demand_idx as usize]
        .cmp(&ctx.demand_keys[b.demand_idx as usize])
        .then_with(|| {
            ctx.supply_keys[a.supply_idx as usize].cmp(&ctx.supply_keys[b.supply_idx as usize])
        })
        .then_with(|| a.orig_idx.cmp(&b.orig_idx))
}

fn build_allocations_batch(
    rows: &[AllocRow],
    group_key_refs: &[GroupKeyRef],
    passes: &[CompiledPass],
    demand_keys: &[Key<'_>],
    supply_keys: &[Key<'_>],
    eff_scale: i8,
    cfg: &WaterfallConfig,
) -> Result<RecordBatch> {
    let eff_precision = ((eff_scale as u8) + 14).min(38);
    let schema = Arc::new(Schema::new(vec![
        Field::new("group_id", DataType::Utf8, false),
        Field::new("pass_name", DataType::Utf8, false),
        Field::new(&cfg.demand_key, DataType::Utf8, false),
        Field::new(&cfg.supply_key, DataType::Utf8, false),
        Field::new("supply_used", DataType::Decimal128(18, cfg.scale), false),
        Field::new("demand_covered", DataType::Decimal128(18, cfg.scale), false),
        Field::new("efficiency", DataType::Decimal128(eff_precision, eff_scale), false),
        Field::new("alloc_seq", DataType::Int64, false),
    ]));

    let n = rows.len();
    let mut gid_bytes = 0usize;
    let mut pname_bytes = 0usize;
    let mut dkey_bytes = 0usize;
    let mut skey_bytes = 0usize;
    for r in rows {
        gid_bytes += 4 + group_key_refs[r.comp_idx as usize]
            .as_str(demand_keys, supply_keys)
            .len();
        pname_bytes += passes[r.pass_idx as usize].name.len();
        dkey_bytes += demand_keys[r.demand_idx as usize].len();
        skey_bytes += supply_keys[r.supply_idx as usize].len();
    }

    let mut gid_builder = StringBuilder::with_capacity(n, gid_bytes);
    let mut pname_builder = StringBuilder::with_capacity(n, pname_bytes);
    let mut dkey_builder = StringBuilder::with_capacity(n, dkey_bytes);
    let mut skey_builder = StringBuilder::with_capacity(n, skey_bytes);
    let mut s_used: Vec<i128> = Vec::with_capacity(n);
    let mut d_cov: Vec<i128> = Vec::with_capacity(n);
    let mut effs: Vec<i128> = Vec::with_capacity(n);
    let mut seqs: Vec<i64> = Vec::with_capacity(n);

    let mut gid_buf = String::with_capacity(64);
    gid_buf.push_str("GRP_");
    let mut last_comp = u32::MAX;

    for (i, r) in rows.iter().enumerate() {
        if r.comp_idx != last_comp {
            last_comp = r.comp_idx;
            gid_buf.truncate(4);
            gid_buf.push_str(
                group_key_refs[r.comp_idx as usize].as_str(demand_keys, supply_keys),
            );
        }
        gid_builder.append_value(&gid_buf);
        pname_builder.append_value(&passes[r.pass_idx as usize].name);
        dkey_builder.append_value(&demand_keys[r.demand_idx as usize]);
        skey_builder.append_value(&supply_keys[r.supply_idx as usize]);
        s_used.push(r.supply_used);
        d_cov.push(r.demand_covered);
        effs.push(r.eff_bp);
        seqs.push((i + 1) as i64);
    }

    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(gid_builder.finish()),
            Arc::new(pname_builder.finish()),
            Arc::new(dkey_builder.finish()),
            Arc::new(skey_builder.finish()),
            Arc::new(
                Decimal128Array::from(s_used)
                    .with_precision_and_scale(18, cfg.scale)
                    .map_err(|e| anyhow::anyhow!("{e}"))?,
            ),
            Arc::new(
                Decimal128Array::from(d_cov)
                    .with_precision_and_scale(18, cfg.scale)
                    .map_err(|e| anyhow::anyhow!("{e}"))?,
            ),
            Arc::new(
                Decimal128Array::from(effs)
                    .with_precision_and_scale(eff_precision, eff_scale)
                    .map_err(|e| anyhow::anyhow!("{e}"))?,
            ),
            Arc::new(Int64Array::from(seqs)),
        ],
    )?)
}

#[allow(clippy::too_many_arguments)]
fn build_demand_residuals_batch(
    demand_keys: &[Key<'_>],
    demand_orig: &[i128],
    d_rem_flat: &[i128],
    d_off: &[usize],
    d_flat_to_global: &[u32],
    group_key_refs: &[GroupKeyRef],
    supply_keys: &[Key<'_>],
    cfg: &WaterfallConfig,
) -> Result<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("group_id", DataType::Utf8, false),
        Field::new(&cfg.demand_key, DataType::Utf8, false),
        Field::new("orig_amt", DataType::Decimal128(18, cfg.scale), false),
        Field::new("covered_amt", DataType::Decimal128(18, cfg.scale), false),
        Field::new("remaining_amt", DataType::Decimal128(18, cfg.scale), false),
    ]));

    let n = demand_keys.len();
    let num_groups = group_key_refs.len();

    let mut gid_bytes = 0usize;
    for g in 0..num_groups {
        let cnt = d_off[g + 1] - d_off[g];
        if cnt > 0 {
            gid_bytes += cnt * (4 + group_key_refs[g].as_str(demand_keys, supply_keys).len());
        }
    }
    let key_bytes: usize = demand_keys.iter().map(|s| s.len()).sum();

    let mut gid_builder = StringBuilder::with_capacity(n, gid_bytes);
    let mut key_builder = StringBuilder::with_capacity(n, key_bytes);
    let mut origs: Vec<i128> = Vec::with_capacity(n);
    let mut covs: Vec<i128> = Vec::with_capacity(n);
    let mut rems: Vec<i128> = Vec::with_capacity(n);

    let mut gid_buf = String::with_capacity(64);
    gid_buf.push_str("GRP_");
    let mut group_pos: Vec<usize> = Vec::with_capacity(16);

    for g in 0..num_groups {
        let lo = d_off[g];
        let hi = d_off[g + 1];
        if lo == hi {
            continue;
        }
        gid_buf.truncate(4);
        gid_buf.push_str(group_key_refs[g].as_str(demand_keys, supply_keys));

        if hi - lo == 1 {
            let idx = d_flat_to_global[lo] as usize;
            let orig = demand_orig[idx];
            let rem = d_rem_flat[lo];
            gid_builder.append_value(&gid_buf);
            key_builder.append_value(&demand_keys[idx]);
            origs.push(orig);
            covs.push(orig - rem);
            rems.push(rem);
        } else {
            group_pos.clear();
            group_pos.extend(lo..hi);
            group_pos.sort_unstable_by(|&a, &b| {
                demand_keys[d_flat_to_global[a] as usize]
                    .cmp(&demand_keys[d_flat_to_global[b] as usize])
            });
            for &pos in &group_pos {
                let idx = d_flat_to_global[pos] as usize;
                let orig = demand_orig[idx];
                let rem = d_rem_flat[pos];
                gid_builder.append_value(&gid_buf);
                key_builder.append_value(&demand_keys[idx]);
                origs.push(orig);
                covs.push(orig - rem);
                rems.push(rem);
            }
        }
    }

    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(gid_builder.finish()),
            Arc::new(key_builder.finish()),
            Arc::new(
                Decimal128Array::from(origs)
                    .with_precision_and_scale(18, cfg.scale)
                    .map_err(|e| anyhow::anyhow!("{e}"))?,
            ),
            Arc::new(
                Decimal128Array::from(covs)
                    .with_precision_and_scale(18, cfg.scale)
                    .map_err(|e| anyhow::anyhow!("{e}"))?,
            ),
            Arc::new(
                Decimal128Array::from(rems)
                    .with_precision_and_scale(18, cfg.scale)
                    .map_err(|e| anyhow::anyhow!("{e}"))?,
            ),
        ],
    )?)
}

#[allow(clippy::too_many_arguments)]
fn build_supply_residuals_batch(
    supply_keys: &[Key<'_>],
    supply_orig: &[i128],
    s_rem_flat: &[i128],
    s_off: &[usize],
    s_flat_to_global: &[u32],
    group_key_refs: &[GroupKeyRef],
    demand_keys: &[Key<'_>],
    cfg: &WaterfallConfig,
) -> Result<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("group_id", DataType::Utf8, false),
        Field::new(&cfg.supply_key, DataType::Utf8, false),
        Field::new("orig_amt", DataType::Decimal128(18, cfg.scale), false),
        Field::new("used_amt", DataType::Decimal128(18, cfg.scale), false),
        Field::new("remaining_amt", DataType::Decimal128(18, cfg.scale), false),
    ]));

    let n = supply_keys.len();
    let num_groups = group_key_refs.len();

    let mut gid_bytes = 0usize;
    for g in 0..num_groups {
        let cnt = s_off[g + 1] - s_off[g];
        if cnt > 0 {
            gid_bytes += cnt * (4 + group_key_refs[g].as_str(demand_keys, supply_keys).len());
        }
    }
    let key_bytes: usize = supply_keys.iter().map(|s| s.len()).sum();

    let mut gid_builder = StringBuilder::with_capacity(n, gid_bytes);
    let mut key_builder = StringBuilder::with_capacity(n, key_bytes);
    let mut origs: Vec<i128> = Vec::with_capacity(n);
    let mut useds: Vec<i128> = Vec::with_capacity(n);
    let mut rems: Vec<i128> = Vec::with_capacity(n);

    let mut gid_buf = String::with_capacity(64);
    gid_buf.push_str("GRP_");
    let mut group_pos: Vec<usize> = Vec::with_capacity(16);

    for g in 0..num_groups {
        let lo = s_off[g];
        let hi = s_off[g + 1];
        if lo == hi {
            continue;
        }
        gid_buf.truncate(4);
        gid_buf.push_str(group_key_refs[g].as_str(demand_keys, supply_keys));

        if hi - lo == 1 {
            let idx = s_flat_to_global[lo] as usize;
            let orig = supply_orig[idx];
            let rem = s_rem_flat[lo];
            gid_builder.append_value(&gid_buf);
            key_builder.append_value(&supply_keys[idx]);
            origs.push(orig);
            useds.push(orig - rem);
            rems.push(rem);
        } else {
            group_pos.clear();
            group_pos.extend(lo..hi);
            group_pos.sort_unstable_by(|&a, &b| {
                supply_keys[s_flat_to_global[a] as usize]
                    .cmp(&supply_keys[s_flat_to_global[b] as usize])
            });
            for &pos in &group_pos {
                let idx = s_flat_to_global[pos] as usize;
                let orig = supply_orig[idx];
                let rem = s_rem_flat[pos];
                gid_builder.append_value(&gid_buf);
                key_builder.append_value(&supply_keys[idx]);
                origs.push(orig);
                useds.push(orig - rem);
                rems.push(rem);
            }
        }
    }

    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(gid_builder.finish()),
            Arc::new(key_builder.finish()),
            Arc::new(
                Decimal128Array::from(origs)
                    .with_precision_and_scale(18, cfg.scale)
                    .map_err(|e| anyhow::anyhow!("{e}"))?,
            ),
            Arc::new(
                Decimal128Array::from(useds)
                    .with_precision_and_scale(18, cfg.scale)
                    .map_err(|e| anyhow::anyhow!("{e}"))?,
            ),
            Arc::new(
                Decimal128Array::from(rems)
                    .with_precision_and_scale(18, cfg.scale)
                    .map_err(|e| anyhow::anyhow!("{e}"))?,
            ),
        ],
    )?)
}

fn read_string_cell(col: &ArrayRef, row: usize) -> Option<String> {
    if col.is_null(row) {
        return None;
    }
    match col.data_type() {
        DataType::Utf8 => col
            .as_any()
            .downcast_ref::<StringArray>()
            .map(|a| a.value(row).to_string()),
        DataType::Int64 => col
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|a| a.value(row).to_string()),
        DataType::Int32 => col
            .as_any()
            .downcast_ref::<Int32Array>()
            .map(|a| a.value(row).to_string()),
        DataType::UInt64 => col
            .as_any()
            .downcast_ref::<UInt64Array>()
            .map(|a| a.value(row).to_string()),
        DataType::UInt32 => col
            .as_any()
            .downcast_ref::<UInt32Array>()
            .map(|a| a.value(row).to_string()),
        _ => None,
    }
}

#[inline]
fn float_to_sort_val(col_name: &str, f: f64, scale: i8) -> Result<SortVal> {
    if !f.is_finite() {
        return Ok(SortVal::Null);
    }
    let factor = pow10(scale as u32)? as f64;
    let scaled = (f * factor).round();
    let min_f64 = i128::MIN as f64;
    let max_excl_f64 = -min_f64;
    if !scaled.is_finite() || scaled < min_f64 || scaled >= max_excl_f64 {
        bail!(
            "waterfall order_by column '{col_name}' overflow rescaling float {f} to scale {scale}"
        );
    }
    Ok(SortVal::Num(scaled as i128))
}

fn is_decimal_str(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    let body = s
        .strip_prefix('-')
        .or_else(|| s.strip_prefix('+'))
        .unwrap_or(s);
    let (int_part, frac_part) = match body.split_once('.') {
        Some((i, f)) => (i, f),
        None => (body, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return false;
    }
    int_part.bytes().all(|b| b.is_ascii_digit()) && frac_part.bytes().all(|b| b.is_ascii_digit())
}

fn str_to_sort_val(col_name: &str, raw: &str, scale: i8) -> Result<SortVal> {
    let s = raw.trim();
    if is_decimal_str(s) {
        let v = parse_decimal_str(s, scale)
            .with_context(|| format!("waterfall order_by column '{col_name}' overflow"))?;
        Ok(SortVal::Num(v))
    } else {
        Ok(SortVal::Str(s.to_string()))
    }
}

fn read_sort_val(
    col_name: &str,
    col: &ArrayRef,
    row: usize,
    plan: OrderColPlan,
) -> Result<SortVal> {
    if col.is_null(row) {
        return Ok(SortVal::Null);
    }
    match col.data_type() {
        DataType::Decimal128(_, s) => {
            let a = col.as_any().downcast_ref::<Decimal128Array>().unwrap();
            let v = rescale_i128(a.value(row), *s, plan.scale)
                .with_context(|| format!("waterfall order_by column '{col_name}' overflow"))?;
            Ok(SortVal::Num(v))
        }
        DataType::Int8 => {
            let a = col.as_any().downcast_ref::<Int8Array>().unwrap();
            let v = rescale_i128(a.value(row) as i128, 0, plan.scale)
                .with_context(|| format!("waterfall order_by column '{col_name}' overflow"))?;
            Ok(SortVal::Num(v))
        }
        DataType::Int16 => {
            let a = col.as_any().downcast_ref::<Int16Array>().unwrap();
            let v = rescale_i128(a.value(row) as i128, 0, plan.scale)
                .with_context(|| format!("waterfall order_by column '{col_name}' overflow"))?;
            Ok(SortVal::Num(v))
        }
        DataType::Int32 => {
            let a = col.as_any().downcast_ref::<Int32Array>().unwrap();
            let v = rescale_i128(a.value(row) as i128, 0, plan.scale)
                .with_context(|| format!("waterfall order_by column '{col_name}' overflow"))?;
            Ok(SortVal::Num(v))
        }
        DataType::Int64 => {
            let a = col.as_any().downcast_ref::<Int64Array>().unwrap();
            let v = rescale_i128(a.value(row) as i128, 0, plan.scale)
                .with_context(|| format!("waterfall order_by column '{col_name}' overflow"))?;
            Ok(SortVal::Num(v))
        }
        DataType::UInt8 => {
            let a = col.as_any().downcast_ref::<UInt8Array>().unwrap();
            let v = rescale_i128(a.value(row) as i128, 0, plan.scale)
                .with_context(|| format!("waterfall order_by column '{col_name}' overflow"))?;
            Ok(SortVal::Num(v))
        }
        DataType::UInt16 => {
            let a = col.as_any().downcast_ref::<UInt16Array>().unwrap();
            let v = rescale_i128(a.value(row) as i128, 0, plan.scale)
                .with_context(|| format!("waterfall order_by column '{col_name}' overflow"))?;
            Ok(SortVal::Num(v))
        }
        DataType::UInt32 => {
            let a = col.as_any().downcast_ref::<UInt32Array>().unwrap();
            let v = rescale_i128(a.value(row) as i128, 0, plan.scale)
                .with_context(|| format!("waterfall order_by column '{col_name}' overflow"))?;
            Ok(SortVal::Num(v))
        }
        DataType::UInt64 => {
            let a = col.as_any().downcast_ref::<UInt64Array>().unwrap();
            let v = rescale_i128(a.value(row) as i128, 0, plan.scale)
                .with_context(|| format!("waterfall order_by column '{col_name}' overflow"))?;
            Ok(SortVal::Num(v))
        }
        DataType::Float32 => {
            let a = col.as_any().downcast_ref::<Float32Array>().unwrap();
            float_to_sort_val(col_name, a.value(row) as f64, plan.scale)
        }
        DataType::Float64 => {
            let a = col.as_any().downcast_ref::<Float64Array>().unwrap();
            float_to_sort_val(col_name, a.value(row), plan.scale)
        }
        DataType::Boolean => {
            let a = col.as_any().downcast_ref::<BooleanArray>().unwrap();
            Ok(SortVal::Num(if a.value(row) { 1 } else { 0 }))
        }
        DataType::Date32 => {
            let a = col.as_any().downcast_ref::<Date32Array>().unwrap();
            let v = a.value(row) as i128;
            Ok(SortVal::Num(if plan.temporal_to_ns {
                v * NS_PER_DAY
            } else {
                v
            }))
        }
        DataType::Date64 => {
            let a = col.as_any().downcast_ref::<Date64Array>().unwrap();
            let v = a.value(row) as i128;
            Ok(SortVal::Num(if plan.temporal_to_ns {
                v * NS_PER_MS
            } else {
                v
            }))
        }
        DataType::Timestamp(unit, _) => {
            let v = match unit {
                TimeUnit::Second => {
                    let a = col.as_any().downcast_ref::<TimestampSecondArray>().unwrap();
                    let raw = a.value(row) as i128;
                    if plan.temporal_to_ns {
                        raw * NS_PER_SEC
                    } else {
                        raw
                    }
                }
                TimeUnit::Millisecond => {
                    let a = col
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .unwrap();
                    let raw = a.value(row) as i128;
                    if plan.temporal_to_ns {
                        raw * NS_PER_MS
                    } else {
                        raw
                    }
                }
                TimeUnit::Microsecond => {
                    let a = col
                        .as_any()
                        .downcast_ref::<TimestampMicrosecondArray>()
                        .unwrap();
                    let raw = a.value(row) as i128;
                    if plan.temporal_to_ns {
                        raw * NS_PER_US
                    } else {
                        raw
                    }
                }
                TimeUnit::Nanosecond => {
                    let a = col
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .unwrap();
                    a.value(row) as i128
                }
            };
            Ok(SortVal::Num(v))
        }
        DataType::Utf8 => {
            let a = col.as_any().downcast_ref::<StringArray>().unwrap();
            str_to_sort_val(col_name, a.value(row), plan.scale)
        }
        DataType::LargeUtf8 => {
            let a = col.as_any().downcast_ref::<LargeStringArray>().unwrap();
            str_to_sort_val(col_name, a.value(row), plan.scale)
        }
        DataType::Utf8View => {
            let a = col.as_any().downcast_ref::<StringViewArray>().unwrap();
            str_to_sort_val(col_name, a.value(row), plan.scale)
        }
        other => bail!("waterfall order_by column '{col_name}' has unsupported type {other:?}"),
    }
}

#[inline]
fn pow10(exp: u32) -> Result<i128> {
    10_i128
        .checked_pow(exp)
        .ok_or_else(|| anyhow::anyhow!("waterfall decimal scale overflow: 10^{exp} exceeds i128"))
}

#[inline]
fn rescale_i128(val: i128, from_scale: i8, to_scale: i8) -> Result<i128> {
    if from_scale == to_scale {
        return Ok(val);
    }
    if to_scale > from_scale {
        let diff = (to_scale as i32 - from_scale as i32) as u32;
        let factor = pow10(diff)?;
        val.checked_mul(factor).ok_or_else(|| {
            anyhow::anyhow!(
                "waterfall decimal overflow rescaling {val} from scale {from_scale} to {to_scale}"
            )
        })
    } else {
        let diff = (from_scale as i32 - to_scale as i32) as u32;
        let div = pow10(diff)?;
        let half = div / 2;
        let adjusted = if val >= 0 {
            val.checked_add(half)
        } else {
            val.checked_sub(half)
        }
        .ok_or_else(|| {
            anyhow::anyhow!(
                "waterfall decimal overflow rounding {val} from scale {from_scale} to {to_scale}"
            )
        })?;
        Ok(adjusted / div)
    }
}

fn parse_decimal_str(raw: &str, scale: i8) -> Result<i128> {
    let s = raw.trim();
    if s.is_empty() {
        bail!("empty decimal string");
    }
    let (neg, body) = if let Some(rest) = s.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = s.strip_prefix('+') {
        (false, rest)
    } else {
        (false, s)
    };
    let (int_part, frac_part) = match body.split_once('.') {
        Some((i, f)) => (i, f),
        None => (body, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        bail!("invalid decimal '{raw}'");
    }
    if !int_part.chars().all(|c| c.is_ascii_digit())
        || !frac_part.chars().all(|c| c.is_ascii_digit())
    {
        bail!("invalid decimal '{raw}'");
    }
    let digits = format!("{int_part}{frac_part}");
    let parsed: i128 = digits
        .parse()
        .with_context(|| format!("decimal overflow '{raw}'"))?;
    let signed = if neg { -parsed } else { parsed };
    let frac_scale = i8::try_from(frac_part.len())
        .with_context(|| format!("decimal scale overflow '{raw}'"))?;
    rescale_i128(signed, frac_scale, scale)
}

#[inline]
fn read_scaled_i128(col: &ArrayRef, row: usize, scale: i8) -> Result<Option<i128>> {
    if col.is_null(row) {
        return Ok(None);
    }
    match col.data_type() {
        DataType::Decimal128(_, s) => {
            let a = col.as_any().downcast_ref::<Decimal128Array>().unwrap();
            Ok(Some(rescale_i128(a.value(row), *s, scale)?))
        }
        DataType::Int64 => {
            let a = col.as_any().downcast_ref::<Int64Array>().unwrap();
            Ok(Some(rescale_i128(a.value(row) as i128, 0, scale)?))
        }
        DataType::Int32 => {
            let a = col.as_any().downcast_ref::<Int32Array>().unwrap();
            Ok(Some(rescale_i128(a.value(row) as i128, 0, scale)?))
        }
        DataType::UInt64 => {
            let a = col.as_any().downcast_ref::<UInt64Array>().unwrap();
            Ok(Some(rescale_i128(a.value(row) as i128, 0, scale)?))
        }
        DataType::UInt32 => {
            let a = col.as_any().downcast_ref::<UInt32Array>().unwrap();
            Ok(Some(rescale_i128(a.value(row) as i128, 0, scale)?))
        }
        DataType::Float64 => {
            let a = col.as_any().downcast_ref::<Float64Array>().unwrap();
            let v = (a.value(row) * (pow10(scale as u32)? as f64)).round() as i128;
            Ok(Some(v))
        }
        DataType::Utf8 => {
            let a = col.as_any().downcast_ref::<StringArray>().unwrap();
            let s = a.value(row).trim();
            if s.is_empty() {
                Ok(None)
            } else {
                Ok(Some(parse_decimal_str(s, scale)?))
            }
        }
        other => bail!("unsupported numeric column type in waterfall: {other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_cfg(eff_col: Option<&str>, scale: i8) -> WaterfallConfig {
        WaterfallConfig {
            supply_key: "col_id".into(),
            supply_amt: "avail_amt".into(),
            demand_key: "exp_id".into(),
            demand_amt: "exp_amt".into(),
            link_supply_key: "col_id".into(),
            link_demand_key: "exp_id".into(),
            link_cap_col: None,
            link_eff_col: eff_col.map(String::from),
            link_weight_col: None,
            link_pass_col: None,
            scale,
            passes: vec![WaterfallPassSpec {
                name: "p1".into(),
                mode: WaterfallMode::Priority,
                filter_value: None,
                order_by: vec![WaterfallOrderSpec {
                    col: "prio".into(),
                    desc: false,
                }],
                max_rounds: 32,
            }],
            max_threads: Some(1),
        }
    }

    fn dec_batch(key_name: &str, amt_name: &str, keys: Vec<&str>, amts: Vec<i128>, p: u8, s: i8) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new(key_name, DataType::Utf8, false),
            Field::new(amt_name, DataType::Decimal128(p, s), false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(keys)),
                Arc::new(Decimal128Array::from(amts).with_precision_and_scale(p, s).unwrap()),
            ],
        )
        .unwrap()
    }

    #[test]
    fn high_scale_efficiency_not_rounded_and_exhausted_supply_has_zero_residual() {
        let supply = dec_batch("col_id", "avail_amt", vec!["C1"], vec![100_00], 18, 2);
        let demand = dec_batch("exp_id", "exp_amt", vec!["E1", "E2"], vec![100_00, 100_00], 18, 2);
        let link_schema = Arc::new(Schema::new(vec![
            Field::new("col_id", DataType::Utf8, false),
            Field::new("exp_id", DataType::Utf8, false),
            Field::new("prio", DataType::Int64, false),
            Field::new("eff", DataType::Decimal128(12, 10), false),
        ]));
        let empty_first = RecordBatch::new_empty(link_schema.clone());
        let links = RecordBatch::try_new(
            link_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["C1", "C1"])),
                Arc::new(StringArray::from(vec!["E1", "E2"])),
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(
                    Decimal128Array::from(vec![3_942_857_143_i128, 10_000_000_000_i128])
                        .with_precision_and_scale(12, 10)
                        .unwrap(),
                ),
            ],
        )
        .unwrap();

        let cfg = base_cfg(Some("eff"), 2);
        let out = execute_waterfall(&[supply.clone()], &[demand.clone()], &[empty_first.clone(), links], &cfg).unwrap();
        let alloc = &out.allocations[0];
        assert_eq!(
            alloc.schema().field_with_name("efficiency").unwrap().data_type(),
            &DataType::Decimal128(24, 10)
        );
        // Supply is completely consumed on E1 (no 0.02 dust leaking to E2).
        assert_eq!(alloc.num_rows(), 1);
        let s_used = alloc.column_by_name("supply_used").unwrap().as_any().downcast_ref::<Decimal128Array>().unwrap();
        let d_cov = alloc.column_by_name("demand_covered").unwrap().as_any().downcast_ref::<Decimal128Array>().unwrap();
        let eff = alloc.column_by_name("efficiency").unwrap().as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!(s_used.value(0), 100_00);
        // 100.00 * 0.3942857143 = 39.4285... -> floor to 39.42 (not 39.43 from rounding eff to 0.3943).
        assert_eq!(d_cov.value(0), 39_42);
        assert_eq!(eff.value(0), 3_942_857_143);

        let s_rem = out.supply_residuals[0]
            .column_by_name("remaining_amt")
            .unwrap()
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(s_rem.value(0), 0);

        // Even with 0 link rows, the output efficiency type reflects the 10-dp input column.
        let empty_out = execute_waterfall(&[supply], &[demand], &[empty_first], &cfg).unwrap();
        assert_eq!(empty_out.allocations[0].num_rows(), 0);
        assert_eq!(
            empty_out.allocations[0]
                .schema()
                .field_with_name("efficiency")
                .unwrap()
                .data_type(),
            &DataType::Decimal128(24, 10)
        );
    }

    #[test]
    fn four_decimal_efficiency_keeps_decimal_18_4_output_type() {
        let supply = dec_batch("col_id", "avail_amt", vec!["C1"], vec![100_00], 18, 2);
        let demand = dec_batch("exp_id", "exp_amt", vec!["E1"], vec![50_00], 18, 2);
        let link_schema = Arc::new(Schema::new(vec![
            Field::new("col_id", DataType::Utf8, false),
            Field::new("exp_id", DataType::Utf8, false),
            Field::new("prio", DataType::Int64, false),
            Field::new("eff", DataType::Decimal128(18, 4), false),
        ]));
        let links = RecordBatch::try_new(
            link_schema,
            vec![
                Arc::new(StringArray::from(vec!["C1"])),
                Arc::new(StringArray::from(vec!["E1"])),
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Decimal128Array::from(vec![8_000_i128]).with_precision_and_scale(18, 4).unwrap()),
            ],
        )
        .unwrap();

        let out = execute_waterfall(&[supply.clone()], &[demand.clone()], &[links.clone()], &base_cfg(Some("eff"), 2)).unwrap();
        assert_eq!(
            out.allocations[0].schema().field_with_name("efficiency").unwrap().data_type(),
            &DataType::Decimal128(18, 4)
        );
        let out_no_col = execute_waterfall(&[supply], &[demand], &[links], &base_cfg(None, 2)).unwrap();
        assert_eq!(
            out_no_col.allocations[0].schema().field_with_name("efficiency").unwrap().data_type(),
            &DataType::Decimal128(18, 4)
        );
    }

    #[test]
    fn efficiency_scale_over_18_and_mul_overflow_return_errors() {
        let supply = dec_batch("col_id", "avail_amt", vec!["C1"], vec![100_00], 18, 2);
        let demand = dec_batch("exp_id", "exp_amt", vec!["E1"], vec![100_00], 18, 2);
        let bad_links = RecordBatch::new_empty(Arc::new(Schema::new(vec![
            Field::new("col_id", DataType::Utf8, false),
            Field::new("exp_id", DataType::Utf8, false),
            Field::new("prio", DataType::Int64, false),
            Field::new("eff", DataType::Decimal128(22, 19), false),
        ])));
        let err = execute_waterfall(&[supply], &[demand], &[bad_links], &base_cfg(Some("eff"), 2))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("eff")
                && err.contains("19")
                && err.contains("ROUND_HALF_UP(eff, 18)")
                && err.contains("decimal(20, 18)"),
            "{err}"
        );

        let huge_s = dec_batch("col_id", "avail_amt", vec!["C1"], vec![10_i128.pow(25)], 38, 9);
        let huge_d = dec_batch("exp_id", "exp_amt", vec!["E1"], vec![10_i128.pow(25)], 38, 9);
        let links_18 = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("col_id", DataType::Utf8, false),
                Field::new("exp_id", DataType::Utf8, false),
                Field::new("prio", DataType::Int64, false),
                Field::new("eff", DataType::Decimal128(20, 18), false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["C1"])),
                Arc::new(StringArray::from(vec!["E1"])),
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(
                    Decimal128Array::from(vec![5 * 10_i128.pow(17)])
                        .with_precision_and_scale(20, 18)
                        .unwrap(),
                ),
            ],
        )
        .unwrap();
        let err = execute_waterfall(&[huge_s], &[huge_d], &[links_18], &base_cfg(Some("eff"), 9))
            .unwrap_err()
            .to_string();
        assert!(err.contains("does not fit decimal(18, 9)"), "{err}");
    }

    #[test]
    fn order_by_date_asc_and_desc_from_demand_side() {
        let supply = dec_batch("col_id", "avail_amt", vec!["C1"], vec![100_00], 18, 2);
        let demand_schema = Arc::new(Schema::new(vec![
            Field::new("exp_id", DataType::Utf8, false),
            Field::new("exp_amt", DataType::Decimal128(18, 2), false),
            Field::new("due_date", DataType::Date32, false),
        ]));
        let demand = RecordBatch::try_new(
            demand_schema,
            vec![
                Arc::new(StringArray::from(vec!["E1", "E2", "E3"])),
                Arc::new(
                    Decimal128Array::from(vec![60_00, 60_00, 60_00])
                        .with_precision_and_scale(18, 2)
                        .unwrap(),
                ),
                Arc::new(Date32Array::from(vec![20_010, 20_000, 20_020])),
            ],
        )
        .unwrap();
        let links = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("col_id", DataType::Utf8, false),
                Field::new("exp_id", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["C1", "C1", "C1"])),
                Arc::new(StringArray::from(vec!["E1", "E2", "E3"])),
            ],
        )
        .unwrap();

        let mut cfg_asc = base_cfg(None, 2);
        cfg_asc.passes[0].order_by = vec![WaterfallOrderSpec {
            col: "due_date".into(),
            desc: false,
        }];
        let out_asc = execute_waterfall(&[supply.clone()], &[demand.clone()], &[links.clone()], &cfg_asc).unwrap();
        let alloc_asc = &out_asc.allocations[0];
        assert_eq!(alloc_asc.num_rows(), 2);
        let exp_asc = alloc_asc
            .column_by_name("exp_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let cov_asc = alloc_asc
            .column_by_name("demand_covered")
            .unwrap()
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(exp_asc.value(0), "E2");
        assert_eq!(cov_asc.value(0), 60_00);
        assert_eq!(exp_asc.value(1), "E1");
        assert_eq!(cov_asc.value(1), 40_00);

        let mut cfg_desc = base_cfg(None, 2);
        cfg_desc.passes[0].order_by = vec![WaterfallOrderSpec {
            col: "due_date".into(),
            desc: true,
        }];
        let out_desc = execute_waterfall(&[supply], &[demand], &[links], &cfg_desc).unwrap();
        let alloc_desc = &out_desc.allocations[0];
        assert_eq!(alloc_desc.num_rows(), 2);
        let exp_desc = alloc_desc
            .column_by_name("exp_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let cov_desc = alloc_desc
            .column_by_name("demand_covered")
            .unwrap()
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(exp_desc.value(0), "E3");
        assert_eq!(cov_desc.value(0), 60_00);
        assert_eq!(exp_desc.value(1), "E1");
        assert_eq!(cov_desc.value(1), 40_00);
    }

    #[test]
    fn order_by_sixth_decimal_efficiency_does_not_tie() {
        let supply = dec_batch("col_id", "avail_amt", vec!["C1"], vec![100_00], 18, 2);
        let demand = dec_batch("exp_id", "exp_amt", vec!["E1", "E2"], vec![100_00, 100_00], 18, 2);
        let links = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("col_id", DataType::Utf8, false),
                Field::new("exp_id", DataType::Utf8, false),
                Field::new("eff", DataType::Decimal128(12, 6), false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["C1", "C1"])),
                Arc::new(StringArray::from(vec!["E1", "E2"])),
                Arc::new(
                    Decimal128Array::from(vec![500_001_i128, 500_002_i128])
                        .with_precision_and_scale(12, 6)
                        .unwrap(),
                ),
            ],
        )
        .unwrap();

        let mut cfg = base_cfg(Some("eff"), 2);
        cfg.passes[0].order_by = vec![WaterfallOrderSpec {
            col: "eff".into(),
            desc: true,
        }];
        let out = execute_waterfall(&[supply.clone()], &[demand.clone()], &[links], &cfg).unwrap();
        let alloc = &out.allocations[0];
        assert_eq!(alloc.num_rows(), 1);
        let exp = alloc
            .column_by_name("exp_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        // E2 has 0.500002 > E1's 0.500001; if rounded to 4 places, E1 would win tie-break.
        assert_eq!(exp.value(0), "E2");

        // Also verify Float64 ordering at >= 12 places and NaN/Inf sorting as Null.
        let float_links = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("col_id", DataType::Utf8, false),
                Field::new("exp_id", DataType::Utf8, false),
                Field::new("score", DataType::Float64, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["C1", "C1"])),
                Arc::new(StringArray::from(vec!["E1", "E2"])),
                Arc::new(Float64Array::from(vec![f64::NAN, 0.000001_f64])),
            ],
        )
        .unwrap();
        let mut cfg_f = base_cfg(None, 2);
        cfg_f.passes[0].order_by = vec![WaterfallOrderSpec {
            col: "score".into(),
            desc: false,
        }];
        let out_f = execute_waterfall(&[supply], &[demand], &[float_links], &cfg_f).unwrap();
        let exp_f = out_f.allocations[0]
            .column_by_name("exp_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        // NaN sorts as Null (last in ASC), so E2 wins.
        assert_eq!(exp_f.value(0), "E2");
    }

    #[test]
    fn order_by_mixed_temporal_and_unsupported_type_errors() {
        let supply = dec_batch("col_id", "avail_amt", vec!["C1"], vec![100_00], 18, 2);
        let demand = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("exp_id", DataType::Utf8, false),
                Field::new("exp_amt", DataType::Decimal128(18, 2), false),
                Field::new("dt", DataType::Date32, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["E1", "E2"])),
                Arc::new(
                    Decimal128Array::from(vec![100_00, 100_00])
                        .with_precision_and_scale(18, 2)
                        .unwrap(),
                ),
                Arc::new(Date32Array::from(vec![10, 20])),
            ],
        )
        .unwrap();
        // E2 gets a Timestamp(Second) on day 5 (5 * 86_400), overriding demand's Date32(20),
        // while E1 is null on link and falls back to demand's Date32(10).
        let links = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("col_id", DataType::Utf8, false),
                Field::new("exp_id", DataType::Utf8, false),
                Field::new("dt", DataType::Timestamp(TimeUnit::Second, None), true),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["C1", "C1"])),
                Arc::new(StringArray::from(vec!["E1", "E2"])),
                Arc::new(TimestampSecondArray::from(vec![None, Some(5_i64 * 86_400)])),
            ],
        )
        .unwrap();
        let mut cfg = base_cfg(None, 2);
        cfg.passes[0].order_by = vec![WaterfallOrderSpec {
            col: "dt".into(),
            desc: false,
        }];
        let out = execute_waterfall(&[supply.clone()], &[demand.clone()], &[links], &cfg).unwrap();
        let exp = out.allocations[0]
            .column_by_name("exp_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(exp.value(0), "E2");

        // Unsupported Decimal256 order_by column returns an error naming the column and type.
        let bad_dec256 = RecordBatch::new_empty(Arc::new(Schema::new(vec![
            Field::new("col_id", DataType::Utf8, false),
            Field::new("exp_id", DataType::Utf8, false),
            Field::new("bad_dec", DataType::Decimal256(40, 4), true),
        ])));
        let mut bad_cfg = base_cfg(None, 2);
        bad_cfg.passes[0].order_by = vec![WaterfallOrderSpec {
            col: "bad_dec".into(),
            desc: false,
        }];
        let err = execute_waterfall(&[supply.clone()], &[demand.clone()], &[bad_dec256], &bad_cfg)
            .unwrap_err()
            .to_string();
        assert!(err.contains("bad_dec") && err.contains("Decimal256"), "{err}");

        // Unsupported List order_by column returns an error naming the column and type.
        let bad_list = RecordBatch::new_empty(Arc::new(Schema::new(vec![
            Field::new("col_id", DataType::Utf8, false),
            Field::new("exp_id", DataType::Utf8, false),
            Field::new(
                "bad_list",
                DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                true,
            ),
        ])));
        bad_cfg.passes[0].order_by = vec![WaterfallOrderSpec {
            col: "bad_list".into(),
            desc: false,
        }];
        let err = execute_waterfall(&[supply.clone()], &[demand.clone()], &[bad_list], &bad_cfg)
            .unwrap_err()
            .to_string();
        assert!(err.contains("bad_list") && err.contains("List"), "{err}");

        // Rescale overflow in order_by returns an error, not Null.
        let overflow_links = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("col_id", DataType::Utf8, false),
                Field::new("exp_id", DataType::Utf8, false),
                Field::new("huge", DataType::Decimal128(38, 0), false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["C1"])),
                Arc::new(StringArray::from(vec!["E1"])),
                Arc::new(
                    Decimal128Array::from(vec![10_i128.pow(36)])
                        .with_precision_and_scale(38, 0)
                        .unwrap(),
                ),
            ],
        )
        .unwrap();
        bad_cfg.passes[0].order_by = vec![WaterfallOrderSpec {
            col: "huge".into(),
            desc: false,
        }];
        let err = execute_waterfall(&[supply], &[demand], &[overflow_links], &bad_cfg)
            .unwrap_err()
            .to_string();
        assert!(err.contains("overflow"), "{err}");
    }

    #[test]
    fn order_by_additional_scalar_types() {
        let supply = dec_batch("col_id", "avail_amt", vec!["C1"], vec![100_00], 18, 2);
        let demand = dec_batch("exp_id", "exp_amt", vec!["E1", "E2"], vec![100_00, 100_00], 18, 2);
        let links = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("col_id", DataType::Utf8, false),
                Field::new("exp_id", DataType::Utf8, false),
                Field::new("b_col", DataType::Boolean, false),
                Field::new("i8_col", DataType::Int8, false),
                Field::new("i16_col", DataType::Int16, false),
                Field::new("u8_col", DataType::UInt8, false),
                Field::new("u16_col", DataType::UInt16, false),
                Field::new("f32_col", DataType::Float32, false),
                Field::new("lstr_col", DataType::LargeUtf8, false),
                Field::new("vstr_col", DataType::Utf8View, false),
                Field::new("d64_col", DataType::Date64, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["C1", "C1"])),
                Arc::new(StringArray::from(vec!["E1", "E2"])),
                Arc::new(BooleanArray::from(vec![true, false])),
                Arc::new(Int8Array::from(vec![5, -1])),
                Arc::new(Int16Array::from(vec![500, -10])),
                Arc::new(UInt8Array::from(vec![20, 10])),
                Arc::new(UInt16Array::from(vec![200, 100])),
                Arc::new(Float32Array::from(vec![2.5_f32, 1.5_f32])),
                Arc::new(LargeStringArray::from(vec!["b", "a"])),
                Arc::new(StringViewArray::from(vec!["b", "a"])),
                Arc::new(Date64Array::from(vec![
                    20_001_i64 * 86_400_000,
                    20_000_i64 * 86_400_000,
                ])),
            ],
        )
        .unwrap();

        for col in [
            "b_col", "i8_col", "i16_col", "u8_col", "u16_col", "f32_col", "lstr_col", "vstr_col",
            "d64_col",
        ] {
            let mut cfg = base_cfg(None, 2);
            cfg.passes[0].order_by = vec![WaterfallOrderSpec {
                col: col.into(),
                desc: false,
            }];
            let out =
                execute_waterfall(&[supply.clone()], &[demand.clone()], &[links.clone()], &cfg)
                    .unwrap();
            let exp = out.allocations[0]
                .column_by_name("exp_id")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert_eq!(exp.value(0), "E2", "ASC failed for column {col}");
        }
    }

    #[test]
    fn parallel_60k_random_matches_single_threaded() {
        struct Rng(u64);
        impl Rng {
            fn next_u64(&mut self) -> u64 {
                let mut x = self.0;
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                self.0 = x;
                x
            }
        }

        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        let n_s = 60_000usize;
        let n_d = 60_000usize;
        let n_l = 70_000usize;
        let n_shared = 10_000usize;

        let mut s_keys = Vec::with_capacity(n_s);
        let mut s_amts = Vec::with_capacity(n_s);
        for i in 0..n_s {
            if i < n_shared {
                s_keys.push(format!("SHARED_KEY_PREFIX_{i:06}"));
            } else if i % 2 == 0 {
                s_keys.push(format!("S_{i:06}"));
            } else {
                s_keys.push(format!("SUPPLY_KEY_PREFIX_{i:06}"));
            }
            s_amts.push(((rng.next_u64() % 10_000) + 100) as i128);
        }

        let mut d_keys = Vec::with_capacity(n_d);
        let mut d_amts = Vec::with_capacity(n_d);
        let mut d_dates = Vec::with_capacity(n_d);
        for j in 0..n_d {
            if j < n_shared {
                d_keys.push(format!("SHARED_KEY_PREFIX_{j:06}"));
            } else if j % 2 == 0 {
                d_keys.push(format!("D_{j:06}"));
            } else {
                d_keys.push(format!("DEMAND_KEY_PREFIX_{j:06}"));
            }
            d_amts.push(((rng.next_u64() % 10_000) + 100) as i128);
            d_dates.push(19_000 + (rng.next_u64() % 120) as i32);
        }

        let supply_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("col_id", DataType::Utf8, false),
                Field::new("avail_amt", DataType::Decimal128(18, 2), false),
            ])),
            vec![
                Arc::new(StringArray::from(s_keys.clone())),
                Arc::new(
                    Decimal128Array::from(s_amts)
                        .with_precision_and_scale(18, 2)
                        .unwrap(),
                ),
            ],
        )
        .unwrap();

        let demand_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("exp_id", DataType::Utf8, false),
                Field::new("exp_amt", DataType::Decimal128(18, 2), false),
                Field::new("due_date", DataType::Date32, false),
            ])),
            vec![
                Arc::new(StringArray::from(d_keys.clone())),
                Arc::new(
                    Decimal128Array::from(d_amts)
                        .with_precision_and_scale(18, 2)
                        .unwrap(),
                ),
                Arc::new(Date32Array::from(d_dates)),
            ],
        )
        .unwrap();

        let link_schema = Arc::new(Schema::new(vec![
            Field::new("col_id", DataType::Utf8, false),
            Field::new("exp_id", DataType::Utf8, false),
            Field::new("cap_amt", DataType::Decimal128(18, 2), true),
            Field::new("pass_tag", DataType::Utf8, false),
            Field::new("prio", DataType::Int32, false),
        ]));

        // Leave 15,000 supplies and 15,000 demands unlinked, and inject ~1,000 unmatched links.
        let half = n_l / 2;
        let mut link_batches = Vec::with_capacity(2);
        for part in 0..2 {
            let count = if part == 0 { half } else { n_l - half };
            let mut l_s = Vec::with_capacity(count);
            let mut l_d = Vec::with_capacity(count);
            let mut l_cap: Vec<Option<i128>> = Vec::with_capacity(count);
            let mut l_pass = Vec::with_capacity(count);
            let mut l_prio = Vec::with_capacity(count);
            for _ in 0..count {
                let r = rng.next_u64();
                if r % 70 == 0 {
                    l_s.push("UNMATCHED_SUPPLY".to_string());
                    l_d.push(d_keys[(rng.next_u64() as usize) % 45_000].clone());
                } else {
                    let si = (rng.next_u64() as usize) % 45_000;
                    let di = (rng.next_u64() as usize) % 45_000;
                    l_s.push(s_keys[si].clone());
                    l_d.push(d_keys[di].clone());
                }
                let cap_r = rng.next_u64();
                l_cap.push(if cap_r % 3 == 0 {
                    None
                } else {
                    Some(((cap_r % 5_000) + 50) as i128)
                });
                l_pass.push(if (rng.next_u64() & 1) == 0 { "P1" } else { "P2" });
                l_prio.push((rng.next_u64() % 100) as i32);
            }
            link_batches.push(
                RecordBatch::try_new(
                    link_schema.clone(),
                    vec![
                        Arc::new(StringArray::from(l_s)),
                        Arc::new(StringArray::from(l_d)),
                        Arc::new(
                            Decimal128Array::from(l_cap)
                                .with_precision_and_scale(18, 2)
                                .unwrap(),
                        ),
                        Arc::new(StringArray::from(l_pass)),
                        Arc::new(Int32Array::from(l_prio)),
                    ],
                )
                .unwrap(),
            );
        }

        let make_cfg = |threads: usize| WaterfallConfig {
            supply_key: "col_id".into(),
            supply_amt: "avail_amt".into(),
            demand_key: "exp_id".into(),
            demand_amt: "exp_amt".into(),
            link_supply_key: "col_id".into(),
            link_demand_key: "exp_id".into(),
            link_cap_col: Some("cap_amt".into()),
            link_eff_col: None,
            link_weight_col: None,
            link_pass_col: Some("pass_tag".into()),
            scale: 2,
            passes: vec![
                WaterfallPassSpec {
                    name: "p1".into(),
                    mode: WaterfallMode::Priority,
                    filter_value: Some("P1".into()),
                    order_by: vec![
                        WaterfallOrderSpec {
                            col: "due_date".into(),
                            desc: false,
                        },
                        WaterfallOrderSpec {
                            col: "prio".into(),
                            desc: true,
                        },
                    ],
                    max_rounds: 32,
                },
                WaterfallPassSpec {
                    name: "p2".into(),
                    mode: WaterfallMode::ProRata,
                    filter_value: Some("P2".into()),
                    order_by: Vec::new(),
                    max_rounds: 8,
                },
            ],
            max_threads: Some(threads),
        };

        let out1 = execute_waterfall(
            &[supply_batch.clone()],
            &[demand_batch.clone()],
            &link_batches,
            &make_cfg(1),
        )
        .unwrap();
        let out8 = execute_waterfall(
            &[supply_batch],
            &[demand_batch],
            &link_batches,
            &make_cfg(8),
        )
        .unwrap();

        assert!(out1.unmatched_links > 0);
        assert!(out1.allocations[0].num_rows() > 0);
        assert_eq!(out1.unmatched_links, out8.unmatched_links);
        assert_eq!(out1.allocations, out8.allocations);
        assert_eq!(out1.demand_residuals, out8.demand_residuals);
        assert_eq!(out1.supply_residuals, out8.supply_residuals);
    }
}
