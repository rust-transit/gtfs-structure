use serde::Serialize;

use crate::{Error, RawGtfs};

pub(crate) fn write_to_writer<W: std::io::Write + std::io::Seek>(
    gtfs: &RawGtfs,
    writer: W,
) -> Result<(), Error> {
    let mut zip = zip::ZipWriter::new(writer);
    write_file(&mut zip, "agency.txt", &gtfs.agencies)?;
    write_optional_file(&mut zip, "calendar.txt", &gtfs.calendar)?;
    write_optional_file(&mut zip, "calendar_dates.txt", &gtfs.calendar_dates)?;
    write_file(&mut zip, "routes.txt", &gtfs.routes)?;
    write_file(&mut zip, "stops.txt", &gtfs.stops)?;
    write_file(&mut zip, "stop_times.txt", &gtfs.stop_times)?;
    write_file(&mut zip, "trips.txt", &gtfs.trips)?;
    write_optional_file(&mut zip, "fare_attributes.txt", &gtfs.fare_attributes)?;
    write_optional_file(&mut zip, "fare_rules.txt", &gtfs.fare_rules)?;
    write_optional_file(&mut zip, "fare_products.txt", &gtfs.fare_products)?;
    write_optional_file(&mut zip, "fare_media.txt", &gtfs.fare_media)?;
    write_optional_file(&mut zip, "rider_categories.txt", &gtfs.rider_categories)?;
    write_optional_file(&mut zip, "frequencies.txt", &gtfs.frequencies)?;
    write_optional_file(&mut zip, "transfers.txt", &gtfs.transfers)?;
    write_optional_file(&mut zip, "pathways.txt", &gtfs.pathways)?;
    write_optional_file(&mut zip, "levels.txt", &gtfs.levels)?;
    write_optional_file(&mut zip, "feed_info.txt", &gtfs.feed_info)?;
    write_optional_file(&mut zip, "shapes.txt", &gtfs.shapes)?;
    write_optional_file(&mut zip, "translations.txt", &gtfs.translations)?;
    write_optional_file(
        &mut zip,
        "ticketing_deep_links.txt",
        &gtfs.ticketing_deep_links,
    )?;
    write_optional_file(
        &mut zip,
        "ticketing_identifiers.txt",
        &gtfs.ticketing_identifiers,
    )?;
    write_optional_file(&mut zip, "attributions.txt", &gtfs.attributions)?;
    write_optional_file(&mut zip, "licenses.txt", &gtfs.licenses)?;
    zip.finish()?;
    Ok(())
}

fn write_file<W, O>(
    zip: &mut zip::ZipWriter<W>,
    file_name: &str,
    objs: &Result<Vec<O>, Error>,
) -> Result<(), Error>
where
    W: std::io::Write + std::io::Seek,
    O: Serialize,
{
    if let Ok(objs) = objs
        && !objs.is_empty()
    {
        zip.start_file(file_name, zip::write::SimpleFileOptions::default())?;
        write_objs(zip, objs, file_name)?;
    }
    Ok(())
}

fn write_optional_file<W, O>(
    zip: &mut zip::ZipWriter<W>,
    file_name: &str,
    objs: &Option<Result<Vec<O>, Error>>,
) -> Result<(), Error>
where
    W: std::io::Write + std::io::Seek,
    O: Serialize,
{
    match objs {
        Some(objs) => write_file(zip, file_name, objs),
        None => Ok(()),
    }
}

fn write_objs<W, O>(
    writer: W,
    objs: impl IntoIterator<Item = O>,
    file_name: &str,
) -> Result<(), Error>
where
    W: std::io::Write,
    O: Serialize,
{
    let mut writer = csv::Writer::from_writer(writer);
    for obj in objs {
        writer.serialize(obj).map_err(|e| Error::CSVWriteError {
            file_name: file_name.to_owned(),
            source: e,
        })?;
    }
    writer.flush()?;
    Ok(())
}
