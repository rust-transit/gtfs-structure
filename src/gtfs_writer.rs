use serde::Serialize;

use crate::{Error, RawGtfs};
use std::fs::File;
use std::path::Path;

pub(crate) fn write_to_path<P>(gtfs: &RawGtfs, path: P) -> Result<(), Error>
where
    P: AsRef<Path>,
{
    let p = path.as_ref();
    if p.extension() == Some(std::ffi::OsStr::new("zip")) {
        let writer = File::create(p)?;
        write_to_writer(gtfs, writer)
    } else {
        write_to_directory(gtfs, p)
    }
}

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

fn write_to_directory(gtfs: &RawGtfs, p: &Path) -> Result<(), Error> {
    std::fs::create_dir_all(p)?;
    write_objs_to_path(p, "agency.txt", &gtfs.agencies)?;
    write_objs_to_optional_path(p, "calendar.txt", &gtfs.calendar)?;
    write_objs_to_optional_path(p, "calendar_dates.txt", &gtfs.calendar_dates)?;
    write_objs_to_path(p, "routes.txt", &gtfs.routes)?;
    write_objs_to_path(p, "stops.txt", &gtfs.stops)?;
    write_objs_to_path(p, "stop_times.txt", &gtfs.stop_times)?;
    write_objs_to_path(p, "trips.txt", &gtfs.trips)?;
    write_objs_to_optional_path(p, "fare_attributes.txt", &gtfs.fare_attributes)?;
    write_objs_to_optional_path(p, "fare_rules.txt", &gtfs.fare_rules)?;
    write_objs_to_optional_path(p, "fare_products.txt", &gtfs.fare_products)?;
    write_objs_to_optional_path(p, "fare_media.txt", &gtfs.fare_media)?;
    write_objs_to_optional_path(p, "rider_categories.txt", &gtfs.rider_categories)?;
    write_objs_to_optional_path(p, "frequencies.txt", &gtfs.frequencies)?;
    write_objs_to_optional_path(p, "transfers.txt", &gtfs.transfers)?;
    write_objs_to_optional_path(p, "pathways.txt", &gtfs.pathways)?;
    write_objs_to_optional_path(p, "levels.txt", &gtfs.levels)?;
    write_objs_to_optional_path(p, "feed_info.txt", &gtfs.feed_info)?;
    write_objs_to_optional_path(p, "shapes.txt", &gtfs.shapes)?;
    write_objs_to_optional_path(p, "translations.txt", &gtfs.translations)?;
    write_objs_to_optional_path(p, "ticketing_deep_links.txt", &gtfs.ticketing_deep_links)?;
    write_objs_to_optional_path(p, "ticketing_identifiers.txt", &gtfs.ticketing_identifiers)?;
    write_objs_to_optional_path(p, "attributions.txt", &gtfs.attributions)?;
    write_objs_to_optional_path(p, "licenses.txt", &gtfs.licenses)?;
    Ok(())
}

fn write_file<W, O>(
    zip: &mut zip::ZipWriter<W>,
    file_name: &str,
    objs: &Result<Vec<O>, Error>,
) -> Result<(), Error>
where
    W: std::io::Write + std::io::Seek,
    O: Serialize + Default,
{
    if let Ok(objs) = objs {
        zip.start_file(file_name, zip::write::SimpleFileOptions::default())?;
        if objs.is_empty() {
            write_header::<_, O>(zip, file_name)?;
        } else {
            write_objs(zip, objs, file_name)?;
        }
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
    if let Some(Ok(objs)) = objs
        && !objs.is_empty()
    {
        zip.start_file(file_name, zip::write::SimpleFileOptions::default())?;
        write_objs(zip, objs, file_name)?;
    }
    Ok(())
}

fn write_objs_to_path<O>(
    dir_path: &Path,
    file_name: &str,
    objs: &Result<Vec<O>, Error>,
) -> Result<(), Error>
where
    O: Serialize + Default,
{
    if let Ok(objs) = objs {
        let writer = File::create(dir_path.join(file_name))?;
        if objs.is_empty() {
            write_header::<_, O>(writer, file_name)?;
        } else {
            write_objs(writer, objs, file_name)?;
        }
    }
    Ok(())
}

fn write_objs_to_optional_path<O>(
    dir_path: &Path,
    file_name: &str,
    objs: &Option<Result<Vec<O>, Error>>,
) -> Result<(), Error>
where
    O: Serialize,
{
    if let Some(Ok(objs)) = objs
        && !objs.is_empty()
    {
        let writer = File::create(dir_path.join(file_name))?;
        write_objs(writer, objs, file_name)?;
    }
    Ok(())
}

fn write_header<W, O>(mut writer: W, file_name: &str) -> Result<(), Error>
where
    W: std::io::Write,
    O: Serialize + Default,
{
    let mut data = Vec::new();
    write_objs(&mut data, [O::default()], file_name)?;
    let header_len = data
        .iter()
        .position(|&b| b == b'\n')
        .map_or(data.len(), |i| i + 1);
    writer.write_all(&data[..header_len])?;
    Ok(())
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
