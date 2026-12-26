//! Shared minimal `serde_json` streaming visitors to keep monomorphization
//! small across `history` and `journal` line parsers.

use std::fmt;

use serde::de::{self, DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};

pub(super) enum Scalar {
    Null,
    Bool(bool),
    U64(u64),
    I64(i64),
    F64(f64),
    Str(String),
    Other,
}

impl Scalar {
    pub(super) fn as_u64(&self) -> Option<u64> {
        match self {
            Scalar::U64(v) => Some(*v),
            Scalar::I64(v) => u64::try_from(*v).ok(),
            _ => None,
        }
    }

    pub(super) fn as_i64(&self) -> Option<i64> {
        match self {
            Scalar::I64(v) => Some(*v),
            Scalar::U64(v) => i64::try_from(*v).ok(),
            _ => None,
        }
    }

    pub(super) fn as_bool(&self) -> Option<bool> {
        match self {
            Scalar::Bool(v) => Some(*v),
            _ => None,
        }
    }

    pub(super) fn into_str(self) -> Option<String> {
        match self {
            Scalar::Str(s) => Some(s),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum MapOutcome {
    Null,
    Object,
    Other,
}

pub(super) type OnField<'a> = dyn FnMut(&str, &mut dyn FieldReader) -> Result<(), ()> + 'a;

pub(super) enum NumSlice<'a> {
    F64(&'a mut [f64]),
    U64(&'a mut [u64]),
}

pub(super) trait FieldReader {
    fn scalar(&mut self) -> Result<Scalar, ()>;
    fn map(&mut self, on_field: &mut OnField<'_>) -> Result<MapOutcome, ()>;
    fn num_seq(&mut self, out: NumSlice<'_>) -> Result<Option<usize>, ()>;
    fn ignore(&mut self) -> Result<(), ()>;
}

pub(super) fn parse_object(text: &str, on_field: &mut OnField<'_>) -> bool {
    let mut de = serde_json::Deserializer::from_str(text);
    let outcome = de.deserialize_map(ObjVisitor(on_field));
    matches!(outcome, Ok(MapOutcome::Object)) && de.end().is_ok()
}

struct FieldAccess<'a, M>(&'a mut M);

impl<'de, M: MapAccess<'de>> FieldReader for FieldAccess<'_, M> {
    fn scalar(&mut self) -> Result<Scalar, ()> {
        self.0.next_value_seed(ScalarSeed).map_err(|_| ())
    }

    fn map(&mut self, on_field: &mut OnField<'_>) -> Result<MapOutcome, ()> {
        self.0.next_value_seed(ObjSeed(on_field)).map_err(|_| ())
    }

    fn num_seq(&mut self, out: NumSlice<'_>) -> Result<Option<usize>, ()> {
        self.0.next_value_seed(NumSeqSeed(out)).map_err(|_| ())
    }

    fn ignore(&mut self) -> Result<(), ()> {
        self.0
            .next_value::<IgnoredAny>()
            .map(|_| ())
            .map_err(|_| ())
    }
}

struct ScalarSeed;

impl<'de> DeserializeSeed<'de> for ScalarSeed {
    type Value = Scalar;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Scalar, D::Error> {
        d.deserialize_any(ScalarVisitor)
    }
}

struct ScalarVisitor;

impl<'de> Visitor<'de> for ScalarVisitor {
    type Value = Scalar;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("JSON value")
    }

    fn visit_unit<E: de::Error>(self) -> Result<Scalar, E> {
        Ok(Scalar::Null)
    }

    fn visit_bool<E: de::Error>(self, v: bool) -> Result<Scalar, E> {
        Ok(Scalar::Bool(v))
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<Scalar, E> {
        Ok(Scalar::U64(v))
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<Scalar, E> {
        Ok(Scalar::I64(v))
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<Scalar, E> {
        Ok(Scalar::F64(v))
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<Scalar, E> {
        Ok(Scalar::Str(v.to_owned()))
    }

    fn visit_string<E: de::Error>(self, v: String) -> Result<Scalar, E> {
        Ok(Scalar::Str(v))
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Scalar, S::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(Scalar::Other)
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Scalar, M::Error> {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(Scalar::Other)
    }
}

struct ObjSeed<'a>(&'a mut OnField<'a>);

impl<'de> DeserializeSeed<'de> for ObjSeed<'_> {
    type Value = MapOutcome;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<MapOutcome, D::Error> {
        d.deserialize_any(ObjVisitor(self.0))
    }
}

struct ObjVisitor<'a>(&'a mut OnField<'a>);

impl<'de> Visitor<'de> for ObjVisitor<'_> {
    type Value = MapOutcome;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("JSON object")
    }

    fn visit_unit<E: de::Error>(self) -> Result<MapOutcome, E> {
        Ok(MapOutcome::Null)
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<MapOutcome, M::Error> {
        while let Some(key) = map.next_key::<String>()? {
            let mut reader = FieldAccess(&mut map);
            if (self.0)(&key, &mut reader).is_err() {
                return Err(de::Error::custom("invalid field"));
            }
        }
        Ok(MapOutcome::Object)
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<MapOutcome, E> {
        Ok(MapOutcome::Other)
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<MapOutcome, E> {
        Ok(MapOutcome::Other)
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<MapOutcome, E> {
        Ok(MapOutcome::Other)
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<MapOutcome, E> {
        Ok(MapOutcome::Other)
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<MapOutcome, E> {
        Ok(MapOutcome::Other)
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<MapOutcome, S::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(MapOutcome::Other)
    }
}

struct NumSeqSeed<'a>(NumSlice<'a>);

impl<'de> DeserializeSeed<'de> for NumSeqSeed<'_> {
    type Value = Option<usize>;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Option<usize>, D::Error> {
        d.deserialize_any(NumSeqVisitor(self.0))
    }
}

struct NumSeqVisitor<'a>(NumSlice<'a>);

impl<'de> Visitor<'de> for NumSeqVisitor<'_> {
    type Value = Option<usize>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("number array")
    }

    fn visit_seq<S: SeqAccess<'de>>(mut self, mut seq: S) -> Result<Option<usize>, S::Error> {
        let mut i = 0usize;
        let mut ok = true;
        while let Some(item) = seq.next_element_seed(ScalarSeed)? {
            match &mut self.0 {
                NumSlice::F64(dst) => {
                    let num = match item {
                        Scalar::F64(v) => Some(v),
                        Scalar::U64(v) => Some(v as f64),
                        Scalar::I64(v) => Some(v as f64),
                        _ => None,
                    };
                    match num {
                        Some(v) if i < dst.len() => dst[i] = v,
                        _ => ok = false,
                    }
                }
                NumSlice::U64(dst) => match item.as_u64() {
                    Some(v) if i < dst.len() => dst[i] = v,
                    _ => ok = false,
                },
            }
            i += 1;
        }
        Ok(ok.then_some(i))
    }

    fn visit_unit<E: de::Error>(self) -> Result<Option<usize>, E> {
        Ok(None)
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Option<usize>, E> {
        Ok(None)
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Option<usize>, E> {
        Ok(None)
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Option<usize>, E> {
        Ok(None)
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Option<usize>, E> {
        Ok(None)
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<Option<usize>, E> {
        Ok(None)
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Option<usize>, M::Error> {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}
