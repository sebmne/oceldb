//! `Display` for a log and its records: which columns their tables have.

use std::fmt::{self, Display, Formatter, Write};

use super::table::{RECORDS, TYPES, Table, list, thousands};
use crate::{Activities, Events, Fields, OCEL, OTypes, Objects, Timestamp, Values};

impl Display for OCEL {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let events = thousands(self.events().len() as u64);
        let objects = thousands(self.objects().len() as u64);
        writeln!(f, "OCEL: {events} events, {objects} objects")?;
        // Passing `f` on keeps the width of the format string.
        self.activities().fmt(f)?;
        f.write_char('\n')?;
        self.otypes().fmt(f)
    }
}

impl Display for Events<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let table = Table {
            title: "events",
            header: ["id", "activity", "time", "objects", "attributes"],
            ends: RECORDS,
        };
        table.write(f, self.clone(), |event, width| {
            let objects = event.links().map(|link| {
                let object = link.object();
                let entry = format!("({}, {})", object.id(), object.otype().name());
                match link.qualifier() {
                    Some(qualifier) => format!("{entry}: {qualifier}"),
                    None => entry,
                }
            });
            [
                event.id().to_owned(),
                event.activity().name().to_owned(),
                event.time().to_string(),
                list(objects, width),
                list(assigned(event.values()), width),
            ]
        })
    }
}

impl Display for Objects<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let table = Table {
            title: "objects",
            header: ["id", "type", "attributes"],
            ends: RECORDS,
        };
        table.write(f, self.clone(), |object, width| {
            let last = object.values_at(Timestamp::from_unix_micros(i64::MAX));
            [
                object.id().to_owned(),
                object.otype().name().to_owned(),
                list(assigned(last), width),
            ]
        })
    }
}

impl Display for Activities<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let table = Table {
            title: "activities",
            header: ["activity", "events", "attributes"],
            ends: TYPES,
        };
        table.write(f, self.clone(), |activity, width| {
            [
                activity.name().to_owned(),
                thousands(activity.events().len() as u64),
                list(declared(activity.fields()), width),
            ]
        })
    }
}

impl Display for OTypes<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let table = Table {
            title: "object types",
            header: ["type", "objects", "attributes"],
            ends: TYPES,
        };
        table.write(f, self.clone(), |otype, width| {
            [
                otype.name().to_owned(),
                thousands(otype.objects().len() as u64),
                list(declared(otype.fields()), width),
            ]
        })
    }
}

/// The name and type of each field.
fn declared(fields: Fields<'_>) -> impl Iterator<Item = String> {
    fields.map(|field| format!("({}, {})", field.name(), field.data_type()))
}

/// The name and type of each field with its value.
fn assigned(values: Values<'_>) -> impl Iterator<Item = String> {
    values.map(|(field, value)| format!("({}, {}): {value}", field.name(), field.data_type()))
}
