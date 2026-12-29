//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! PostgreSQL catalog relations visible to the binder and the executor.
//! Base OIDs come from the CATALOG declarations in PostgreSQL 16
//! src/include/catalog. Views do not have fixed bootstrap identifiers.
//! Columns whose native types are not exposed by the dialect (name,
//! internal "char", int2vector) are projected as their textual values.

use super::{Columns, LType};
use crate::logical::Element;
use LType::{Bool as B, Int as L, Int2 as S, Int4 as I, Oid as O, Real as R, Text as T};

const A: LType = LType::Array(Element::Text);
const OIDS: LType = LType::Array(Element::Oid);
const POSITIONS: LType = LType::Array(Element::Int2);

pub(super) struct Relation {
    pub name: &'static str,
    pub oid: Option<i64>,
    pub columns: Columns,
    /// No supported DDL creates rows in this catalog.
    pub empty: bool,
}

pub(super) fn lookup(name: &str) -> Option<&'static Relation> {
    RELATIONS.iter().find(|r| r.name == name)
}

macro_rules! relation {
    ($name:literal,$oid:expr,$empty:literal,{$($column:ident:$ty:ident),+ $(,)?})=>{
        Relation {name:$name,oid:$oid,empty:$empty,columns:&[$((stringify!($column),$ty)),+]}
    };
}

pub(super) const RELATIONS: &[Relation] = &[
    relation!("information_schema.key_column_usage", None, false, {
        constraint_name: T, table_schema: T, table_name: T, column_name: T,
        ordinal_position: I, constraint_schema: T,
    }),
    relation!("pg_am", Some(2601), false, {
        oid: O, amname: T, amtype: T, amhandler: O, tableoid: O,
    }),
    relation!("pg_attrdef", Some(2604), false, {
        adrelid: O, adnum: I, adbin: T, oid: O, tableoid: O,
    }),
    relation!("pg_attribute", Some(1249), false, {
        attrelid: O, attname: T, atttypid: O, atttypmod: I, attnum: I, atthasdef: B,
        attnotnull: B, attcollation: O, attidentity: T, attgenerated: T, attisdropped: B,
        attstattarget: I, attstorage: T, attlen: S, attalign: T, attislocal: B,
        attoptions: A, attfdwoptions: A, attcompression: T, atthasmissing: B,
        attmissingval: T, tableoid: O,
    }),
    relation!("pg_class", Some(1259), false, {
        oid: O, relnamespace: O, relname: T, relkind: T, relchecks: I, relhasindex: B,
        relhasrules: B, relhastriggers: B, relrowsecurity: B, relforcerowsecurity: B,
        relispartition: B, reltablespace: O, reloftype: O, relpersistence: T,
        relreplident: T, relam: O, reltoastrelid: O, relpartbound: T, relowner: O,
        reltype: O, relpages: I, reltuples: R, relallvisible: I, relallfrozen: I, relacl: A,
        relfrozenxid: I, reloptions: A, relispopulated: B, relminmxid: I, relnatts: S,
        tableoid: O,
    }),
    relation!("pg_collation", Some(3456), false, {
        oid: O, collname: T, collnamespace: O, collowner: O, collencoding: I, tableoid: O,
    }),
    relation!("pg_constraint", Some(2606), false, {
        oid: O, conrelid: O, conindid: O, contype: T, conname: T, condeferrable: B,
        condeferred: B, conparentid: O, confrelid: O, conperiod: B, tableoid: O,
    }),
    relation!("pg_database", Some(1262), false, {
        oid: O, datname: T, datdba: O, encoding: I, datcollate: T, datctype: T,
        datfrozenxid: O, datacl: A, datistemplate: B, datconnlimit:I,datminmxid:O,
        datlocprovider:T,daticulocale:T,datcollversion:T,daticurules:T,dattablespace:O,tableoid:O,
    }),
    relation!("pg_largeobject_metadata",Some(2995),true,{
        oid:O,lomowner:O,lomacl:A,tableoid:O,
    }),
    relation!("pg_db_role_setting",Some(2964),true,{
        setrole:O,setdatabase:O,setconfig:A,tableoid:O,
    }),
    relation!("pg_shseclabel",Some(3592),true,{
        objoid:O,classoid:O,provider:T,label:T,tableoid:O,
    }),
    relation!("pg_depend", Some(2608), false, {
        classid: O, objid: O, objsubid: I, refclassid: O, refobjid: O, refobjsubid: I,
        deptype: T, tableoid: O,
    }),
    relation!("pg_index", Some(2610), false, {
        indexrelid: O, indrelid: O, indisprimary: B, indisunique: B, indisclustered: B,
        indisvalid: B, indisreplident: B, indkey: T, indexprs: T, indnkeyatts: S,
        indnatts: S, indnullsnotdistinct: B, indisready: B, tableoid: O,
    }),
    relation!("pg_indexes", None, false, {
        schemaname: T, tablename: T, indexname: T, tablespace: T, indexdef: T,
    }),
    relation!("pg_language", Some(2612), false, {
        oid: O, lanname: T, lanpltrusted: B, lanplcallfoid: O, laninline: O, lanvalidator: O,
        lanacl: A, lanowner: O, lanispl: B, tableoid: O,
    }),
    relation!("pg_namespace", Some(2615), false, {
        oid: O, nspname: T, nspowner: O, nspacl: A, tableoid: O,
    }),
    relation!("pg_proc", Some(1255), false, {
        oid: O, proname: T, prolang: O, pronargs: S, proargtypes: T, prorettype: O,
        proacl: A, pronamespace: O, proowner: O, prokind: T, prosrc: T, proargnames: A,
        proretset: B, tableoid: O,
    }),
    relation!("pg_rewrite", Some(2618), false, {
        oid: O, rulename: T, ev_class: O, ev_type: T, is_instead: B, ev_enabled: T,
        tableoid: O,
    }),
    relation!("pg_roles", None, false, {
        oid: O, rolname: T,
    }),
    relation!("pg_sequence", Some(2224), false, {
        seqrelid: O, seqtypid: O, seqstart: L, seqincrement: L, seqmax: L, seqmin: L,
        seqcache: L, seqcycle: B, tableoid: O,
    }),
    relation!("pg_settings", None, false, {
        name: T, setting: T,
    }),
    relation!("pg_tablespace", Some(1213), false, {
        oid: O, spcname: T, spcowner: O, spcacl: A, spcoptions: A, tableoid: O,
    }),
    relation!("pg_type", Some(1247), false, {
        oid: O, typname: T, typcollation: O, typnamespace: O, typacl: A, typowner: O,
        typelem: O, typrelid: O, typarray: O, typtype: T, typisdefined: B, typstorage: T,
        typlen: S, typalign: T, tableoid: O,
    }),
    relation!("pg_views", None, false, {
        schemaname: T, viewname: T, viewowner: T, definition: T,
    }),
    relation!("pg_amop", Some(2602), true, {
        oid: O, amopfamily: O, tableoid: O,
    }),
    relation!("pg_amproc", Some(2603), true, {
        oid: O, amprocfamily: O, tableoid: O,
    }),
    relation!("pg_cast", Some(2605), true, {
        oid: O, castsource: O, casttarget: O, castfunc: O, castcontext: T, castmethod: T,
        tableoid: O,
    }),
    relation!("pg_conversion", Some(2607), true, {
        oid: O, conname: T, connamespace: O, conowner: O, tableoid: O,
    }),
    relation!("pg_default_acl", Some(826), true, {
        oid: O, defaclrole: O, defaclnamespace: O, defaclobjtype: T, defaclacl: A,
        tableoid: O,
    }),
    relation!("pg_description", Some(2609), true, {
        objoid: O, classoid: O, objsubid: I, description: T, tableoid: O,
    }),
    relation!("pg_event_trigger", Some(3466), true, {
        oid: O, evtname: T, evtenabled: T, evtevent: T, evtowner: O, evttags: A, evtfoid: O,
        tableoid: O,
    }),
    relation!("pg_extension", Some(3079), true, {
        oid: O, extname: T, extnamespace: O, extowner: O, extrelocatable: B, extversion: T,
        extconfig: OIDS, extcondition: A, tableoid: O,
    }),
    relation!("pg_foreign_data_wrapper", Some(2328), true, {
        oid: O, fdwname: T, fdwowner: O, fdwhandler: O, fdwvalidator: O, fdwacl: A,
        fdwoptions: A, tableoid: O,
    }),
    relation!("pg_foreign_server", Some(1417), true, {
        oid: O, srvname: T, srvowner: O, srvfdw: O, srvtype: T, srvversion: T, srvacl: A,
        srvoptions: A, tableoid: O,
    }),
    relation!("pg_foreign_table", Some(3118), true, {
        ftrelid: O, ftserver: O, ftoptions: A, tableoid: O,
    }),
    relation!("pg_inherits", Some(2611), true, {
        inhrelid: O, inhparent: O, inhseqno: I, inhdetachpending: B, tableoid: O,
    }),
    relation!("pg_init_privs", Some(3394), true, {
        objoid: O, classoid: O, objsubid: I, initprivs: A, privtype: T, tableoid: O,
    }),
    relation!("pg_opclass", Some(2616), true, {
        oid: O, opcmethod: O, opcname: T, opcnamespace: O, opcowner: O, tableoid: O,
    }),
    relation!("pg_operator", Some(2617), true, {
        oid: O, oprname: T, oprnamespace: O, oprowner: O, oprkind: T, oprleft: O,
        oprright: O, oprcode: O, tableoid: O,
    }),
    relation!("pg_opfamily", Some(2753), true, {
        oid: O, opfmethod: O, opfname: T, opfnamespace: O, opfowner: O, tableoid: O,
    }),
    relation!("pg_partitioned_table", Some(3350), true, {
        partrelid: O, partclass: OIDS, tableoid: O,
    }),
    relation!("pg_policy", Some(3256), true, {
        polname: T, polpermissive: B, polroles: OIDS, polqual: T, polwithcheck: T, polcmd: T,
        polrelid: O, oid: O, tableoid: O,
    }),
    relation!("pg_publication", Some(6104), true, {
        oid: O, pubname: T, puballtables: B, pubowner: O, pubinsert: B, pubupdate: B,
        pubdelete: B, pubtruncate: B, pubviaroot: B, tableoid: O,
    }),
    relation!("pg_publication_namespace", Some(6237), true, {
        pnpubid: O, pnnspid: O, oid: O, tableoid: O,
    }),
    relation!("pg_publication_rel", Some(6106), true, {
        prpubid: O, prrelid: O, prqual: T, prattrs: POSITIONS, prexcept: B, oid: O, tableoid: O,
    }),
    relation!("pg_range", Some(3541), true, {
        rngtypid: O, rngmultitypid: O, tableoid: O,
    }),
    relation!("pg_seclabels", None, true, {
        label: T, provider: T, classoid: O, objoid: O, objsubid: I,
    }),
    relation!("pg_statistic_ext", Some(3381), true, {
        oid: O, stxrelid: O, stxnamespace: O, stxname: T, stxkind: T, stxstattarget: I,
        stxowner: O, tableoid: O,
    }),
    relation!("pg_subscription", Some(6100), true, {
        oid: O, subname: T, subowner: O, subconninfo: T, subslotname: T, subsynccommit: T,
        subpublications: A, subbinary: B, substream: T, subtwophasestate: T,
        subdisableonerr: B, subpasswordrequired: B, subrunasowner: B, suborigin: T,
        subdbid: O, subenabled: B, tableoid: O,
    }),
    relation!("pg_transform", Some(3576), true, {
        oid: O, trftype: O, trflang: O, trffromsql: O, trftosql: O, tableoid: O,
    }),
    relation!("pg_trigger", Some(2620), true, {
        oid: O, tgrelid: O, tgname: T, tgenabled: T, tgparentid: O, tgisinternal: B,
        tableoid: O,
    }),
    relation!("pg_ts_config", Some(3602), true, {
        oid: O, cfgname: T, cfgnamespace: O, cfgowner: O, cfgparser: O, tableoid: O,
    }),
    relation!("pg_ts_dict", Some(3600), true, {
        oid: O, dictname: T, dictnamespace: O, dictowner: O, dicttemplate: O,
        dictinitoption: T, tableoid: O,
    }),
    relation!("pg_ts_parser", Some(3601), true, {
        oid: O, prsname: T, prsnamespace: O, prsstart: O, prstoken: O, prsend: O,
        prsheadline: O, prslextype: O, tableoid: O,
    }),
    relation!("pg_ts_template", Some(3764), true, {
        oid: O, tmplname: T, tmplnamespace: O, tmplinit: O, tmpllexize: O, tableoid: O,
    }),
];
