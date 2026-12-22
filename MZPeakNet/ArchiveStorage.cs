namespace MZPeak.Storage;

using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using System.IO.Compression;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Formats.Asn1;

using ParquetSharp.IO;
using System.Text;
using Microsoft.Extensions.Logging;

using ParquetSharp;
using ParquetSharp.Arrow;
using MZPeak.ControlledVocabulary;
using System.Net.Http.Headers;
using System.Threading;
using System.IO.MemoryMappedFiles;

using DecryptionConfigurations = Dictionary<string, ParquetSharp.FileDecryptionProperties>;
using Apache.Arrow;
using Apache.Arrow.Types;
using Org.BouncyCastle.Crypto.Parameters;
using Org.BouncyCastle.Crypto.Signers;
using MathNet.Numerics;

#region Index File Implementation

public enum EntityTypeTag
{
    Spectrum,
    Chromatogram,
    WavelengthSpectrum,
    Provenance,
    Other
}

[JsonConverter(typeof(EntityTypeJsonConverter))]
public record struct EntityType(EntityTypeTag Tag, string? Value) : IComparable<EntityTypeTag>
{
    public int CompareTo(EntityTypeTag other)
    {
        return Tag.CompareTo(other);
    }

    public static EntityType Spectrum => new(EntityTypeTag.Spectrum, null);
    public static EntityType Chromatogram => new(EntityTypeTag.Chromatogram, null);
    public static EntityType WavelengthSpectrum => new(EntityTypeTag.WavelengthSpectrum, null);
    public static EntityType Provenance => new(EntityTypeTag.Provenance, null);
}


class EntityTypeJsonConverter : JsonConverter<EntityType>
{
    public override EntityType Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType != JsonTokenType.String)
        {
            throw new JsonException();
        }

        var val = reader.GetString()?.ToLower();
        if (val == null) throw new JsonException("Entity type JSON cannot be null");
        return val switch
        {
            "spectrum" => new EntityType(EntityTypeTag.Spectrum, null),
            "chromatogram" => new EntityType(EntityTypeTag.Chromatogram, null),
            "wavelength spectrum" => new EntityType(EntityTypeTag.WavelengthSpectrum, null),
            "provenance" => EntityType.Provenance,
            _ => new EntityType(EntityTypeTag.Other, val)
        };
    }

    public override void Write(Utf8JsonWriter writer, EntityType value, JsonSerializerOptions options)
    {
        if (value.Tag == EntityTypeTag.Other)
        {
            writer.WriteStringValue(value.Value);
        }
        else
        {
            var text = value.Tag switch
            {
                EntityTypeTag.Spectrum => "spectrum",
                EntityTypeTag.Chromatogram => "chromatogram",
                EntityTypeTag.WavelengthSpectrum => "wavelength spectrum",
                EntityTypeTag.Provenance => "provenance",
                _ => throw new NotImplementedException()
            };
            writer.WriteStringValue(text);
        }

    }
}


public enum DataKindTag
{
    DataArrays,
    Metadata,
    Scans,
    Precursors,
    SelectedIons,
    Products,
    Peaks,

    Signature,
    SDRF,
    Other,
    Proprietary
}


[JsonConverter(typeof(DataKindTJsonConverter))]
public record struct DataKind(DataKindTag Tag, string? Value) : IComparable<DataKindTag>
{
    public int CompareTo(DataKindTag other)
    {
        return Tag.CompareTo(other);
    }

    public static DataKind DataArrays => new(DataKindTag.DataArrays, null);
    public static DataKind Metadata => new(DataKindTag.Metadata, null);
    public static DataKind Peaks => new(DataKindTag.Peaks, null);
    public static DataKind Proprietary => new(DataKindTag.Proprietary, null);
    public static DataKind Scans => new(DataKindTag.Scans, null);
    public static DataKind Precursors => new(DataKindTag.Precursors, null);
    public static DataKind SelectedIons => new(DataKindTag.SelectedIons, null);
    public static DataKind Products => new(DataKindTag.Products, null);
    public static DataKind Signature => new(DataKindTag.Signature, null);
}


class DataKindTJsonConverter : JsonConverter<DataKind>
{
    public override DataKind Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType != JsonTokenType.String)
        {
            throw new JsonException();
        }

        var val = reader.GetString()?.ToLower();
        if (val == null) throw new JsonException("Data kind JSON cannot be null");
        return val switch
        {
            "data arrays" => new(DataKindTag.DataArrays, null),
            "data_arrays" => new(DataKindTag.DataArrays, null),
            "metadata" => new(DataKindTag.Metadata, null),
            "scans" => new(DataKindTag.Scans, null),
            "precursors" => new(DataKindTag.Precursors, null),
            "selected_ions" => new(DataKindTag.SelectedIons, null),
            "products" => new(DataKindTag.Products, null),
            "peaks" => new(DataKindTag.Peaks, null),
            "proprietary" => new(DataKindTag.Proprietary, null),
            "signature" => DataKind.Signature,
            "sdrf" => new(DataKindTag.SDRF, null),
            _ => new(DataKindTag.Other, val)
        };
    }

    public override void Write(Utf8JsonWriter writer, DataKind value, JsonSerializerOptions options)
    {
        if (value.Tag == DataKindTag.Other)
        {
            writer.WriteStringValue(value.Value);
        }
        else
        {
            var text = value.Tag switch
            {
                DataKindTag.DataArrays => "data_arrays",
                DataKindTag.Metadata => "metadata",
                DataKindTag.Scans => "scans",
                DataKindTag.Precursors => "precursors",
                DataKindTag.SelectedIons => "selected_ions",
                DataKindTag.Products => "products",
                DataKindTag.Peaks => "peaks",
                DataKindTag.Proprietary => "proprietary",
                DataKindTag.Signature => "signature",
                DataKindTag.SDRF => "sdrf",
                _ => throw new NotImplementedException()
            };
            writer.WriteStringValue(text);
        }

    }
}

/// <summary>
/// JSON codec for serializing ["list", "of", "strings"] as "list.of.strings" and deserializing
/// back to the original. Also handles reading the original.
/// </summary>
class DotPathJsonConverter : JsonConverter<List<string>>
{
    public override List<string>? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        List<string> values = [];
        if (reader.TokenType == JsonTokenType.StartArray)
        {
            while (reader.Read())
            {
                if (reader.TokenType == JsonTokenType.String)
                {
                    var value = reader.GetString();
                    if (value == null) throw new JsonException("Unexpected null value");
                    values.Add(value);
                }
                else if (reader.TokenType == JsonTokenType.EndArray) break;
                else throw new JsonException("Expected only a string or an array of strings");
            }
        }
        else if (reader.TokenType == JsonTokenType.String)
        {
            var value = reader.GetString();
            if (value == null) throw new JsonException("Unexpected null value");
            values = value.Split(".").ToList();
        }
        else throw new JsonException("Expected only a string or an array of strings");
        return values;
    }

    public override void Write(Utf8JsonWriter writer, List<string> value, JsonSerializerOptions options)
    {
        writer.WriteStringValue(string.Join('.', value));
    }
}


[JsonUnmappedMemberHandling(JsonUnmappedMemberHandling.Disallow)]
public record class ColumnMapping
{
    [JsonPropertyName("name")]
    public string Name { get; set; }

    [JsonPropertyName("path")]
    [JsonConverter(typeof(DotPathJsonConverter))]
    public List<string> Path { get; set; }

    [JsonPropertyName("accession")]
    public string? Accession { get; set; }

    [JsonPropertyName("unit")]
    public string? Unit { get; set; }

    [JsonPropertyName("term_marker")]
    public bool? TermMarker { get; set; }

    [JsonIgnore]
    public string? CURIE => Accession;
    [JsonIgnore]
    public string? UnitCURIE => Unit;

    public string Leaf() => Path.Last();

    public Param Create(object? rawValue = null) => new Param(Name, Accession, rawValue, Unit);

    public ColumnMapping(string name, List<string> path, string? accession, string? unit)
    {
        Name = name;
        Path = path;
        Accession = accession;
        Unit = unit;
    }

    public int? FindColumnIndexIn(SchemaDescriptor schema)
    {
        var path = string.Join(".", Path);
        for (var i = 0; i < schema.NumColumns; i++)
        {
            var col = schema.Column(i);
            if (col.Path.ToDotString() == path)
            {
                return i;
            }
        }
        return null;
    }

    public (IArrowArray Min, IArrowArray Max, long NullCount)? Statistics(ParquetFileReader reader)
    {
        var colIndex = FindColumnIndexIn(reader.FileMetaData.Schema);
        if (colIndex == null) return null;
        IArrowArrayBuilder? minBuilder = null;
        IArrowArrayBuilder? maxBuilder = null;
        PhysicalType? physicalType = null;
        long nullCount = 0;
        for (var i = 0; i < reader.FileMetaData.NumRowGroups; i++)
        {
            var rg = reader.RowGroup(i);
            var col = rg.MetaData.GetColumnChunkMetaData(colIndex.Value);
            var stats = col.Statistics;
            if (stats != null && stats.HasMinMax)
            {
                nullCount += stats.NullCount;
                physicalType = stats.PhysicalType;
                switch (stats.PhysicalType)
                {
                    case PhysicalType.Boolean:
                        {
                            if (minBuilder == null || maxBuilder == null)
                            {
                                minBuilder = new BooleanArray.Builder();
                                maxBuilder = new BooleanArray.Builder();
                            }
                            var groupMin = Convert.ToBoolean(stats.MinUntyped);
                            var groupMax = Convert.ToBoolean(stats.MaxUntyped);
                            ((BooleanArray.Builder)minBuilder).Append(groupMin);
                            ((BooleanArray.Builder)maxBuilder).Append(groupMax);
                            break;
                        }
                    case PhysicalType.Float:
                        {
                            if (minBuilder == null || maxBuilder == null)
                            {
                                minBuilder = new FloatArray.Builder();
                                maxBuilder = new FloatArray.Builder();
                            }
                            var groupMin = (float)Convert.ToDouble(stats.MinUntyped);
                            var groupMax = (float)Convert.ToDouble(stats.MaxUntyped);
                            ((FloatArray.Builder)minBuilder).Append(groupMin);
                            ((FloatArray.Builder)maxBuilder).Append(groupMax);
                            break;
                        }
                    case PhysicalType.Double:
                        {
                            if (minBuilder == null || maxBuilder == null)
                            {
                                minBuilder = new DoubleArray.Builder();
                                maxBuilder = new DoubleArray.Builder();
                            }
                            var groupMin = Convert.ToDouble(stats.MinUntyped);
                            var groupMax = Convert.ToDouble(stats.MaxUntyped);
                            ((DoubleArray.Builder)minBuilder).Append(groupMin);
                            ((DoubleArray.Builder)maxBuilder).Append(groupMax);
                            break;
                        }
                    case PhysicalType.Int32:
                        {
                            if (minBuilder == null || maxBuilder == null)
                            {
                                minBuilder = new Int32Array.Builder();
                                maxBuilder = new Int32Array.Builder();
                            }
                            var groupMin = Convert.ToInt32(stats.MinUntyped);
                            var groupMax = Convert.ToInt32(stats.MaxUntyped);
                            ((Int32Array.Builder)minBuilder).Append(groupMin);
                            ((Int32Array.Builder)maxBuilder).Append(groupMax);
                            break;
                        }
                    case PhysicalType.Int64:
                        {
                            if (minBuilder == null || maxBuilder == null)
                            {
                                minBuilder = new Int64Array.Builder();
                                maxBuilder = new Int64Array.Builder();
                            }
                            var groupMin = Convert.ToInt64(stats.MinUntyped);
                            var groupMax = Convert.ToInt64(stats.MaxUntyped);
                            ((Int64Array.Builder)minBuilder).Append(groupMin);
                            ((Int64Array.Builder)maxBuilder).Append(groupMax);
                            break;
                        }
                    case PhysicalType.ByteArray:
                    case PhysicalType.Int96:
                    case PhysicalType.FixedLenByteArray:
                        {
                            break;
                        }
                }
            }
        }

        if (minBuilder != null && maxBuilder != null)
        {
            switch (physicalType)
            {
                case PhysicalType.Boolean:
                    {
                        var minArr = ((BooleanArray.Builder)minBuilder).Build();
                        var maxArr = ((BooleanArray.Builder)maxBuilder).Build();
                        return (minArr, maxArr, nullCount);
                    }
                case PhysicalType.Float:
                    {
                        var minArr = ((FloatArray.Builder)minBuilder).Build();
                        var maxArr = ((FloatArray.Builder)maxBuilder).Build();
                        return (minArr, maxArr, nullCount);
                    }
                case PhysicalType.Double:
                    {
                        var minArr = ((DoubleArray.Builder)minBuilder).Build();
                        var maxArr = ((DoubleArray.Builder)maxBuilder).Build();
                        return (minArr, maxArr, nullCount);
                    }
                case PhysicalType.Int32:
                    {
                        var minArr = ((Int32Array.Builder)minBuilder).Build();
                        var maxArr = ((Int32Array.Builder)maxBuilder).Build();
                        return (minArr, maxArr, nullCount);
                    }
                case PhysicalType.Int64:
                    {
                        var minArr = ((Int64Array.Builder)minBuilder).Build();
                        var maxArr = ((Int64Array.Builder)maxBuilder).Build();
                        return (minArr, maxArr, nullCount);
                    }
                case PhysicalType.ByteArray:
                case PhysicalType.Int96:
                case PhysicalType.FixedLenByteArray:
                    {
                        return null;
                    }
            }
        }
        return null;
    }

    public override string ToString()
    {
        return $"ColumnMapping {{ Name = {Name}, Path = [{string.Join(',', Path)}], Accession = {Accession}, Unit = {Unit} }}";
    }
}


[JsonUnmappedMemberHandling(JsonUnmappedMemberHandling.Disallow)]
public record FileIndexEntry
{
    [JsonPropertyName("name")]
    public string Name { get; set; }

    [JsonPropertyName("entity_type")]
    public EntityType EntityType { get; set; }

    [JsonPropertyName("data_kind")]
    public DataKind DataKind { get; set; }

    [JsonPropertyName("parameters")]
    public List<Param> Params { get; set; }

    [JsonPropertyName("column_mapping")]
    public List<ColumnMapping> ColumnMappings { get; set; }

    [JsonPropertyName("checksum")]
    public string? Checksum { get; set; }

    public ColumnMapping? ColumnMappingForAccession(string accession) => ColumnMappings.Find(c => c.Accession == accession);
    public ColumnMapping? ColumnMappingForName(string name) => ColumnMappings.Find(c => c.Name == name);

    public static FileIndexEntry FromEntityAndData(EntityType entityType, DataKind dataKind, List<Param>? @params = null, List<ColumnMapping>? columnMappings = null, string? checksum = null)
    {
        string entityTypeTag = "";
        switch (entityType.Tag)
        {
            case EntityTypeTag.Chromatogram:
                {
                    entityTypeTag = "chromatograms";
                    break;
                }
            case EntityTypeTag.Spectrum:
                {
                    entityTypeTag = "spectra";
                    break;
                }
            case EntityTypeTag.WavelengthSpectrum:
                {
                    entityTypeTag = "wavelength_spectra";
                    break;
                }
            case EntityTypeTag.Other:
                {
                    throw new NotImplementedException(entityType.ToString());
                }
        }
        string dataKindTag = "";
        switch (dataKind.Tag)
        {
            case DataKindTag.DataArrays:
                {
                    dataKindTag = "data";
                    break;
                }
            case DataKindTag.Metadata:
                {
                    dataKindTag = "metadata";
                    break;
                }
            case DataKindTag.Scans:
                {
                    dataKindTag = "metadata_scans";
                    break;
                }
            case DataKindTag.Precursors:
                {
                    dataKindTag = "metadata_precursors";
                    break;
                }
            case DataKindTag.SelectedIons:
                {
                    dataKindTag = "metadata_selected_ions";
                    break;
                }
            case DataKindTag.Products:
                {
                    dataKindTag = "metadata_products";
                    break;
                }
            case DataKindTag.Peaks:
                {
                    dataKindTag = "peaks";
                    break;
                }
            case DataKindTag.Proprietary:
                {
                    dataKindTag = dataKind.Value ?? dataKind.Tag.ToString();
                    break;
                }
            case DataKindTag.Other:
                {
                    dataKindTag = dataKind.Value ?? dataKind.Tag.ToString();
                    break;
                }
        }
        return new FileIndexEntry(
            string.Format("{0}_{1}.parquet", entityTypeTag, dataKindTag),
            entityType,
            dataKind,
            @params ?? [],
            columnMappings ?? [],
            checksum: checksum
        );
    }

    public FileIndexEntry(string name, EntityType entityType, DataKind dataKind, List<Param>? @params = null, List<ColumnMapping>? columnMappings = null, string? checksum = null)
    {
        Name = name;
        EntityType = entityType;
        DataKind = dataKind;
        Params = @params ?? [];
        ColumnMappings = columnMappings ?? [];
        Checksum = checksum;
    }

    public override string ToString()
    {
        return $@"FileIndexEntry({Name}, {EntityType}, {DataKind}, [{string.Join(", ", Params.Select(p => p.ToString()))}], [{string.Join(", ", ColumnMappings.Select(e => e.ToString()))}], Checksum = {Checksum})";
    }
}


[JsonUnmappedMemberHandling(JsonUnmappedMemberHandling.Disallow)]
public class FileIndex
{
    public const string FILE_NAME = "mzpeak_index.json";

    [JsonPropertyName("files")]
    public List<FileIndexEntry> Files { get; set; }

    [JsonPropertyName("metadata")]
    public JsonObject Metadata { get; set; }

    public FileIndexEntry? FindEntry(EntityType entityType, DataKind dataKind)
    {
        foreach (var entry in Files)
        {
            if (entry.DataKind == dataKind && entry.EntityType == entityType)
                return entry;
        }
        return null;
    }

    public static DecryptionConfigurations UniformDecryption(FileDecryptionProperties decryptionProperties)
    {
        DecryptionConfigurations decryptionConfigs = new();
        List<DataKind> dataKinds = [
            DataKind.DataArrays,
            DataKind.Peaks,
            DataKind.Metadata,
            DataKind.Scans,
            DataKind.Precursors,
            DataKind.SelectedIons,
            DataKind.Products,
            DataKind.Proprietary,
        ];
        List<EntityType> entityTypes = [
            EntityType.Spectrum,
            EntityType.Chromatogram,
            EntityType.WavelengthSpectrum,
        ];
        foreach (var e in entityTypes)
        {
            foreach (var d in dataKinds)
            {
                decryptionConfigs[FileIndexEntry.FromEntityAndData(e, d).Name] = decryptionProperties;
            }
        }
        return decryptionConfigs;
    }

    public FileIndex()
    {
        Files = new List<FileIndexEntry>();
        Metadata = new JsonObject();
    }
}


public class MzPeakFacetNamespace
{
    public EntityType EntityType { get; set; }
    public IMZPeakArchiveStorage Storage { get; set; }

    public override string ToString()
    {
        return $"MzPeakFacetNamespace({EntityType} with {FileIndex.Files.Count(e => e.EntityType == EntityType)} files from {Storage})";
    }

    public FileIndex FileIndex => Storage.FileIndex();

    public MzPeakFacetNamespace(EntityType entityType, IMZPeakArchiveStorage storage)
    {
        EntityType = entityType;
        Storage = storage;
    }

    public FileReader? OpenDataKind(DataKind dataKind, ReaderProperties? props = null, ArrowReaderProperties? arrowProps = null)
    {
        var entry = FileIndex.FindEntry(EntityType, dataKind);
        if (entry == null) return null;
        return Storage.OpenFromFileIndexEntry(entry, props, arrowProps);
    }

    public bool Has(DataKind dataKind) => FileIndex.FindEntry(EntityType, dataKind) != null;

    public FileIndexEntry? FindEntry(DataKind dataKind) => FileIndex.FindEntry(EntityType, dataKind);

    public List<ColumnMapping>? ColumnMappings(DataKind dataKind) => FileIndex.FindEntry(EntityType, dataKind)?.ColumnMappings;

    public FileReader? OpenMetadata(ReaderProperties? props = null, ArrowReaderProperties? arrowProps = null) => OpenDataKind(DataKind.Metadata, props, arrowProps);
    public FileReader? OpenScans(ReaderProperties? props = null, ArrowReaderProperties? arrowProps = null) => OpenDataKind(DataKind.Scans, props, arrowProps);
    public FileReader? OpenPrecursors(ReaderProperties? props = null, ArrowReaderProperties? arrowProps = null) => OpenDataKind(DataKind.Precursors, props, arrowProps);
    public FileReader? OpenSelectedIons(ReaderProperties? props = null, ArrowReaderProperties? arrowProps = null) => OpenDataKind(DataKind.SelectedIons, props, arrowProps);
    public FileReader? OpenProducts(ReaderProperties? props = null, ArrowReaderProperties? arrowProps = null) => OpenDataKind(DataKind.Products, props, arrowProps);
}

#endregion

/// <summary>
/// A common interface for reading mzPeak archives from different types of underlying storage
/// including local ZIP archives and directories, in-memory ZIP archives, or remote ZIP archives
/// accessed over HTTP(S).
/// </summary>
public interface IMZPeakArchiveStorage : IDisposable
{
    internal static ILogger? Logger = null;

    public DecryptionConfigurations DecryptionConfigurations { get; set; }

    /// <summary>
    /// Get the list of file names in the archive. This may include files not in the index.
    /// </summary>
    /// <returns></returns>
    public List<string> FileNames();

    /// <summary>
    /// Open the archive member corresponding to `entityType` and `dataKind`, if one exists.
    ///
    /// If multiple matches exist, only the first is returned.
    /// </summary>
    /// <param name="entityType"></param>
    /// <param name="dataKind"></param>
    /// <returns></returns>
    public Stream? OpenEntry(EntityType entityType, DataKind dataKind)
    {
        var entry = FileIndex().FindEntry(entityType, dataKind);
        if (entry == null)
        {
            return null;
        }
        else
        {
            return OpenStream(entry.Name);
        }
    }

    public MzPeakFacetNamespace? OpenNamespace(EntityType entityType)
    {
        var ns = new MzPeakFacetNamespace(entityType, this);
        return ns.Has(DataKind.Metadata) ? ns : null;
    }

    public FileReader? OpenFromFileIndexEntry(FileIndexEntry entry, ReaderProperties? props = null, ArrowReaderProperties? arrowProps = null)
    {
        if (props == null)
            props = ReaderProperties.GetDefaultReaderProperties();
        if (arrowProps == null)
            arrowProps = ArrowReaderProperties.GetDefault();
        if (entry == null) return null;
        var stream = OpenStream(entry.Name);
        Logger?.LogTrace("Opening {entry}", entry);
        if (DecryptionConfigurations.ContainsKey(entry.Name))
        {
            Logger?.LogTrace("{entry} has decryption config", entry);
            props.FileDecryptionProperties = DecryptionConfigurations[entry.Name];
        }
        return stream == null ? null : new FileReader(
            new ManagedRandomAccessFile(stream),
            props,
            arrowProps
        );
    }

    /// <summary>
    /// Open an entry and compute the SHA512 checksum from the byte stream
    /// </summary>
    /// <param name="entry">The entry to check</param>
    /// <returns>The checksum as a hex string if it could be computed</returns>
    public string? ChecksumEntry(FileIndexEntry entry)
    {
        var stream = OpenEntry(entry.EntityType, entry.DataKind);
        if (stream == null) return null;
        var chk = SHA512.Create();
        var digest = chk.ComputeHash(stream);
        return BitConverter.ToString(digest).Replace("-", "").ToLower();
    }

    /// <summary>
    /// Check if an entry's checksum matches the checksum stored in the file index.
    /// </summary>
    /// <param name="entry">The entry to check</param>
    /// <returns>Whether the checksums match, or could be computed and compared at all</returns>
    public bool? CheckFileIntegrity(FileIndexEntry entry)
    {
        if (entry.Checksum == null) return null;
        var chk = ChecksumEntry(entry);
        return chk == null ? null : chk == entry.Checksum;
    }

    /// <summary>
    /// Check if all the entries in the archive match their checksums.
    /// </summary>
    /// <returns>
    ///     Whether all the files were valid, and which entries failed to validate
    /// </returns>
    public (bool, List<(FileIndexEntry, string?)>) CheckArchiveIntegrity()
    {
        List<(FileIndexEntry, string?)> failed = [];
        var valid = true;
        foreach (var entry in FileIndex().Files)
        {
            var state = CheckFileIntegrity(entry);
            switch (state)
            {
                case true:
                    {
                        continue;
                    }
                case false:
                case null:
                    {
                        valid &= false;
                        failed.Add((entry, ChecksumEntry(entry)));
                        break;
                    }
            }
        }
        return (valid, failed);
    }

    /// <summary>
    /// Open the spectrum data arrays volume, if it exists, null otherwise.
    /// </summary>
    /// <returns></returns>
    public FileReader? SpectrumData(long bufferSize = 4096 * 4, bool prebuffer = false)
    {
        var entry = FileIndex().FindEntry(EntityType.Spectrum, DataKind.DataArrays);
        var arrowProps = ArrowReaderProperties.GetDefault();
        arrowProps.BatchSize = bufferSize;
        arrowProps.PreBuffer = prebuffer;
        if (entry == null) return null;
        return OpenFromFileIndexEntry(entry, null, arrowProps);
    }

    /// <summary>
    /// Open the spectrum data arrays volume containing explicitly centroided peaks, if it exists, null otherwise.
    /// </summary>
    /// <returns></returns>
    public FileReader? SpectrumPeaks(long bufferSize = 4096 * 4, bool prebuffer = false)
    {
        var entry = FileIndex().FindEntry(EntityType.Spectrum, DataKind.Peaks);
        var arrowProps = ArrowReaderProperties.GetDefault();
        arrowProps.BatchSize = bufferSize;
        arrowProps.PreBuffer = prebuffer;
        if (entry == null) return null;
        return OpenFromFileIndexEntry(entry, null, arrowProps);
    }

    /// <summary>
    /// Open the chromatogram data arrays volume, if it exists, null otherwise.
    /// </summary>
    /// <returns></returns>
    public FileReader? ChromatogramData(long bufferSize = 4096)
    {
        var entry = FileIndex().FindEntry(EntityType.Chromatogram, DataKind.DataArrays);
        var arrowProps = ArrowReaderProperties.GetDefault();
        arrowProps.BatchSize = bufferSize;
        if (entry == null) return null;
        return OpenFromFileIndexEntry(entry, null, arrowProps);
    }

    /// <summary>
    /// Open the spectrum metadata volume, if it exists, null otherwise.
    /// </summary>
    /// <returns></returns>
    public FileReader? SpectrumMetadata()
    {
        var entry = FileIndex().FindEntry(EntityType.Spectrum, DataKind.Metadata);
        if (entry == null) return null;
        return OpenFromFileIndexEntry(entry, null, null);
    }

    public FileReader? SpectrumMetadataScans()
    {
        var entry = FileIndex().FindEntry(EntityType.Spectrum, DataKind.Scans);
        if (entry == null) return null;
        return OpenFromFileIndexEntry(entry, null, null);
    }

    public FileReader? SpectrumMetadataPrecursors()
    {
        var entry = FileIndex().FindEntry(EntityType.Spectrum, DataKind.Precursors);
        if (entry == null) return null;
        return OpenFromFileIndexEntry(entry, null, null);
    }

    public FileReader? SpectrumMetadataSelectedIons()
    {
        var entry = FileIndex().FindEntry(EntityType.Spectrum, DataKind.SelectedIons);
        if (entry == null) return null;
        return OpenFromFileIndexEntry(entry, null, null);
    }

    /// <summary>
    /// Open the chromatogram metadata volume, if it exists, null otherwise.
    /// </summary>
    /// <returns></returns>
    public FileReader? ChromatogramMetadata()
    {
        var entry = FileIndex().FindEntry(EntityType.Chromatogram, DataKind.Metadata);
        if (entry == null) return null;
        return OpenFromFileIndexEntry(entry);
    }

    public FileReader? ChromatogramMetadataPrecursors()
    {
        var entry = FileIndex().FindEntry(EntityType.Chromatogram, DataKind.Precursors);
        if (entry == null) return null;
        return OpenFromFileIndexEntry(entry, null, null);
    }

    public FileReader? ChromatogramMetadataSelectedIons()
    {
        var entry = FileIndex().FindEntry(EntityType.Chromatogram, DataKind.SelectedIons);
        if (entry == null) return null;
        return OpenFromFileIndexEntry(entry, null, null);
    }

    public FileReader? ChromatogramMetadataProducts()
    {
        var entry = FileIndex().FindEntry(EntityType.Chromatogram, DataKind.Products);
        if (entry == null) return null;
        return OpenFromFileIndexEntry(entry, null, null);
    }

    /// <summary>
    /// Open the wavelength spectrum metadata volume, if it exists, null otherwise.
    /// </summary>
    /// <returns></returns>
    public FileReader? WavelengthSpectrumMetadata()
    {
        var entry = FileIndex().FindEntry(EntityType.WavelengthSpectrum, DataKind.Metadata);
        if (entry == null) return null;
        return OpenFromFileIndexEntry(entry);
    }

    /// <summary>
    /// Open the wavelength spectrum data arrays volume, if it exists, null otherwise.
    /// </summary>
    /// <returns></returns>
    public FileReader? WavelengthSpectrumData()
    {
        var entry = FileIndex().FindEntry(EntityType.WavelengthSpectrum, DataKind.DataArrays);
        if (entry == null) return null;
        return OpenFromFileIndexEntry(entry);
    }

    /// <summary>
    /// Open the requested file name in the archive
    /// </summary>
    /// <param name="name">The file name to open</param>
    /// <returns>Readable, seekable stream</returns>
    public Stream OpenStream(string name);

    /// <summary>
    /// Access the file index from the archive
    /// </summary>
    /// <returns></returns>
    public FileIndex FileIndex();
}


/// <summary>
/// A facade around a single Stream that spans only a byte range
/// </summary>
public class StreamSegment : Stream, IDisposable
{
    /// <summary>
    /// The underlying stream to read from
    /// </summary>
    Stream Stream;

    /// <summary>
    /// The offset in the underlying stream to the segment's first byte
    /// </summary>
    long Offset;

    /// <summary>
    /// The length of the segment in bytes
    /// </summary>
    long SegmentLength;

    /// <summary>
    /// Whether or not to leave the underlying stream open when this stream is closed
    /// </summary>
    bool LeaveOpen;

    /// <summary>
    /// Create a new Stream object that spans a segment of an existing Stream.
    /// </summary>
    /// <param name="stream">The stream to read from</param>
    /// <param name="offset">The offset to the 0th byte in the segment</param>
    /// <param name="length">The length of the segment in bytes</param>
    /// <param name="leaveOpen">Whether or not to leave the underlying stream open when this stream is closed</param>
    public StreamSegment(Stream stream, long offset, long length, bool leaveOpen = false)
    {
        Stream = stream;
        Offset = offset;
        SegmentLength = length;
        LeaveOpen = leaveOpen;
        Configure();
    }

    void IDisposable.Dispose()
    {
        if (!LeaveOpen)
        {
            Stream.Dispose();
        }
    }

    public override bool CanRead => true;

    public override bool CanSeek => true;

    public override bool CanWrite => false;

    public override long Length => SegmentLength;

    public override long Position
    {
        get => Stream.Position - Offset;
        set => Stream.Position = Offset + value;
    }

    public override void Flush() => Stream.Flush();

    public override int Read(byte[] buffer, int offset, int count)
    {
        long bytesToRead = count - offset;
        if (Position + bytesToRead > SegmentLength)
        {
            bytesToRead = SegmentLength - Position;
        }
        return Stream.Read(buffer, offset, (int)bytesToRead);
    }

    public override long Seek(long offset, SeekOrigin origin)
    {
        switch (origin)
        {
            case SeekOrigin.Begin:
                {
                    Position = offset < SegmentLength ? offset : SegmentLength;
                    break;
                }
            case SeekOrigin.Current:
                {
                    Position = Position + offset < SegmentLength ? Position + offset : SegmentLength;
                    break;
                }
            case SeekOrigin.End:
                {
                    throw new NotImplementedException();
                }
        }
        return Position;
    }

    public override void SetLength(long value)
    {
        throw new NotImplementedException();
    }

    public override void Write(byte[] buffer, int offset, int count)
    {
        throw new NotImplementedException();
    }

    public void Configure()
    {
        Stream.Seek(Offset, SeekOrigin.Begin);
    }
}


#region ZIP Archive Reading

/// <summary>
/// A base class providing common methods for mzPeak ZIP archive reading.
/// </summary>
public abstract class BaseZipArchive : IMZPeakArchiveStorage
{
    static int ZIP_LEADER = 0x04034b50;

    protected List<string> fileNames;
    protected FileIndex fileIndex;

    public DecryptionConfigurations DecryptionConfigurations { get; set; }

    /// <summary>
    /// Check if the provided bytes matches the ZIP magic bytes
    /// </summary>
    /// <param name="data">Bytes to compare</param>
    /// <returns>Whether the bytes imply this is a ZIP archive</returns>
    public static bool IsZipArchiveHeader(byte[] data)
    {
        if (data == null || data.Length < 4) return false;
        return BitConverter.ToInt32(data, 0) == ZIP_LEADER;
    }

    /// <summary>
    /// Check if this stream is a ZIP archive by checking if it starts with ZIP magic bytes
    /// </summary>
    /// <param name="stream"></param>
    /// <returns></returns>
    public static bool IsStreamZip(Stream stream)
    {
        long? pos = null;
        if (stream.CanSeek)
        {
            pos = stream.Position;
        }

        byte[] buf = [0, 0, 0, 0];
        stream.ReadExactly(buf);
        if (stream.CanSeek && pos != null)
        {
            stream.Position = pos.Value;
        }
        return IsZipArchiveHeader(buf);
    }

    public BaseZipArchive(DecryptionConfigurations? decryptionConfigurations = null)
    {
        fileNames = new List<string>();
        fileIndex = new FileIndex();
        DecryptionConfigurations = decryptionConfigurations ?? new();
    }

    public List<string> FileNames()
    {
        return fileNames;
    }

    public FileIndex FileIndex()
    {
        return fileIndex;
    }

    /// <summary>
    /// Open the main archive stream which will be used to access the contained entry files.
    /// </summary>
    /// <returns></returns>
    public abstract Stream OpenArchiveStream();

    /// <summary>
    /// Get a `ZipArchive` instance handle wrapping the entire archive stream
    /// </summary>
    /// <returns></returns>
    public virtual ZipArchive OpenArchive()
    {
        var stream = OpenArchiveStream();
        return new ZipArchive(stream, ZipArchiveMode.Read);
    }

    /// <summary>
    /// Open a specific file entry in the ZIP archive
    /// </summary>
    /// <param name="name"></param>
    /// <returns></returns>
    public abstract Stream OpenStream(string name);

    /// <summary>
    /// Find and load the mzPeak file index JSON from the ZIP archive, as well as enumerating
    /// the files in the archive to match up with the index contents.
    /// </summary>
    /// <exception cref="InvalidDataException">If the index file was not successfully parsed</exception>
    /// <exception cref="FileNotFoundException">If the index file is not found</exception>
    protected void ExtractInitialMetadata()
    {
        List<string> fileNames = [];
        FileIndex? fileIndex = null;
        using (var archive = OpenArchive())
        {
            foreach (var entry in archive.Entries)
            {
                fileNames.Add(entry.Name);
                if (entry.Name == Storage.FileIndex.FILE_NAME)
                {
                    using (var stream = new StreamReader(entry.Open()))
                    {
                        var indexJson = stream.ReadToEnd();
                        fileIndex = JsonSerializer.Deserialize<FileIndex>(indexJson);
                        if (fileIndex == null) throw new InvalidDataException($"Index JSON file did not deserialize successfully from {indexJson}");
                    }
                }
            }
        }
        this.fileNames = fileNames;
        if (fileIndex == null)
            throw new FileNotFoundException("Index JSON file not found");
        this.fileIndex = fileIndex;
    }

    /// <summary>
    /// A method to open an archive entry as a SegmentStream, assuming the underlying ZIP archive
    /// source supports having multiple independent cursors e.g. like a file on disk opened for reading
    /// multiple times.
    /// </summary>
    /// <param name="name">The name of the ZIP entry to open</param>
    /// <returns></returns>
    /// <exception cref="FileNotFoundException">When the provided name is not found</exception>
    /// <exception cref="InvalidDataException">When the ZIP entry is compressed. Only uncompressed members are supported</exception>
    protected virtual Stream OpenStreamIsolated(string name)
    {
        Stream stream;
        long length = 0;
        long offset = 0;
        using (stream = OpenArchiveStream())
        {

            var archive = new ZipArchive(stream, ZipArchiveMode.Read);
            var entry = archive.GetEntry(name);
            if (entry == null)
                throw new FileNotFoundException(name);

            // Hacky means of checking that the file isn't compressed since the actual compression
            // method isn't exposed by the ZipArchiveEntry API
            if (entry.Length != entry.CompressedLength)
                throw new InvalidDataException("File in MZPeak ZIP Archive cannot be stored with compression");

            length = entry.Length;
            // Hacky means of getting the offset of the file contents since it isn't exposed either
            using (var substreamNotSeekable = entry.Open())
                offset = stream.Position;
        }
        stream = OpenArchiveStream();
        var segStream = new StreamSegment(stream, offset, length);
        return segStream;
    }

    /// <summary>
    /// A method to open an archive entry as a SegmentStream, re-using the archive's stream. This implies that
    /// there may not be more than one opened entry at a time. This is needed when the archive cannot be re-opened
    /// like when wrapping a MemoryStream.
    /// </summary>
    /// <param name="name">The name of the ZIP entry to open</param>
    /// <returns></returns>
    /// <exception cref="FileNotFoundException">When the provided name is not found</exception>
    /// <exception cref="InvalidDataException">When the ZIP entry is compressed. Only uncompressed members are supported</exception>
    protected virtual Stream OpenStreamShared(string name)
    {
        long offset = 0;
        long length;
        var stream = OpenArchiveStream();
        var archive = new ZipArchive(stream, ZipArchiveMode.Read, leaveOpen: true);
        var entry = archive.GetEntry(name);
        if (entry == null)
            throw new FileNotFoundException(name);

        // Hacky means of checking that the file isn't compressed
        if (entry.Length != entry.CompressedLength)
            throw new InvalidDataException("File in MZPeak ZIP Archive cannot be stored with compression");

        length = entry.Length;

        // Hacky means of getting the offset of the file contents
        using (var substreamNotSeekable = entry.Open())
            offset = stream.Position;

        // Don't close the shared main stream
        var segStream = new StreamSegment(stream, offset, length, true);
        return segStream;
    }

    void IDisposable.Dispose()
    {

    }
}


public class LocalZipArchive : BaseZipArchive
{
    public string Path;

    public LocalZipArchive(string path, DecryptionConfigurations? decryptionConfigurations = null) : base(decryptionConfigurations)
    {
        Path = path;
        ExtractInitialMetadata();
    }

    public override Stream OpenArchiveStream()
    {
        var stream = File.OpenRead(Path);
        return new BufferedStream(stream);
    }

    public override Stream OpenStream(string name) => OpenStreamIsolated(name);
}


public class ZipArchiveStream<T> : BaseZipArchive, IDisposable where T : Stream
{
    T Stream;

    public ZipArchiveStream(T stream, DecryptionConfigurations? decryptionConfigurations = null) : base(decryptionConfigurations)
    {
        Stream = stream;
        if (!Stream.CanRead) throw new InvalidOperationException("Stream must be readable");
        if (!Stream.CanSeek) throw new InvalidOperationException("Stream must be seekable");
        ExtractInitialMetadata();
    }

    void IDisposable.Dispose() => Stream.Dispose();

    public override ZipArchive OpenArchive()
    {
        var stream = OpenArchiveStream();
        return new ZipArchive(stream, ZipArchiveMode.Read, leaveOpen: true);
    }

    public override Stream OpenArchiveStream()
    {
        return Stream;
    }

    public override Stream OpenStream(string name) => OpenStreamShared(name);
}


public class MemoryMappedZipArchive : BaseZipArchive, IDisposable
{
    public string? Path { get; protected set; }
    public MemoryMappedFile Handle { get; protected set; }

    public MemoryMappedZipArchive(MemoryMappedFile handle)
    {
        Path = null;
        Handle = handle;
        ExtractInitialMetadata();
    }

    public MemoryMappedZipArchive(string path)
    {
        Path = path;

        Handle = MemoryMappedFile.CreateFromFile(
            new FileStream(Path, FileMode.Open, FileAccess.Read, FileShare.Read),
            null,
            0,
            MemoryMappedFileAccess.Read,
            HandleInheritability.Inheritable,
            false
        );
        ExtractInitialMetadata();
    }

    public override Stream OpenArchiveStream() => Handle.CreateViewStream();

    public override Stream OpenStream(string name) => OpenStreamShared(name);

    void IDisposable.Dispose()
    {
        Handle.Dispose();
    }
}


#endregion

#region HTTP Reading

/// <summary>
/// A seekable read-only file stream-like API around an HTTP(S) URL.
///
/// The stream itself is unbuffered. If buffering is desired, wrap in a BufferedStream.
///
/// Requires that the host supports Range Requests (https://developer.mozilla.org/en-US/docs/Web/HTTP/Guides/Range_requests)
/// </summary>
public class HttpStream : Stream
{
    private static readonly HttpClient defaultHttpClient;

    static HttpStream()
    {
        defaultHttpClient = new HttpClient();
    }

    protected HttpClient? localClient = null;
    public Uri Url;
    protected long _position;
    protected long _length;

    public HttpClient Client
    {
        get => localClient == null ? defaultHttpClient : localClient;
        set => localClient = value;
    }

    public override bool CanRead => true;

    public override bool CanSeek => true;

    public override bool CanWrite => false;

    public override long Length => _length;

    public override long Position { get => _position; set => Seek(value, SeekOrigin.Begin); }

    public HttpStream(Uri uri, HttpClient? client = null)
    {
        Url = uri;
        if (client != null) Client = client;
        _position = 0;
        _length = 0;
        FetchSize();
    }

    public HttpStream(string url, HttpClient? client = null) : this(new Uri(url), client)
    { }

    protected void FetchSize()
    {
        var msg = new HttpRequestMessage()
        {
            Method = HttpMethod.Head,
            RequestUri = Url
        };
        var resp = Client.Send(msg).EnsureSuccessStatusCode();

        var sizeHeader = resp.Content.Headers.GetValues("Content-Length").First();
        _length = Convert.ToInt64(sizeHeader);
    }

    public override void Flush()
    {
        throw new NotImplementedException();
    }

    protected byte[] FetchRange(long start, long end)
    {
        var msg = new HttpRequestMessage
        {
            Method = HttpMethod.Get,
            RequestUri = Url,
        };
        msg.Headers.Range = new RangeHeaderValue(start, end);
        var resp = Client.Send(msg).EnsureSuccessStatusCode();
        var stream = resp.Content.ReadAsStream();
        var buf = new byte[end - start];
        stream.ReadExactly(buf);
        return buf;
    }

    protected async Task<byte[]> FetchRangeAsync(long start, long end, CancellationToken cancellationToken)
    {
        var msg = new HttpRequestMessage
        {
            Method = HttpMethod.Get,
            RequestUri = Url,
        };
        msg.Headers.Range = new RangeHeaderValue(start, end);
        var resp = (await Client.SendAsync(msg, cancellationToken)).EnsureSuccessStatusCode();
        return await resp.Content.ReadAsByteArrayAsync(cancellationToken);
    }

    public override int Read(byte[] buffer, int offset, int count)
    {
        long bytesToRead = count - offset;
        if (Position + bytesToRead > _length)
        {
            bytesToRead = _length - Position;
        }

        var result = FetchRange(Position, Position + bytesToRead);
        var view = new Span<byte>(buffer);
        result.CopyTo(view.Slice(offset));
        _position += bytesToRead;
        return (int)bytesToRead;
    }

    public override async Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
    {
        long bytesToRead = count - offset;
        if (Position + bytesToRead > _length)
        {
            bytesToRead = _length - Position;
        }

        var result = await FetchRangeAsync(Position, Position + bytesToRead, cancellationToken);

        result.CopyTo(buffer, offset);
        _position += result.Length;
        return result.Length;
    }

    public override long Seek(long offset, SeekOrigin origin)
    {
        var before = _position;
        switch (origin)
        {
            case SeekOrigin.Begin:
                {
                    _position = offset;
                    break;
                }
            case SeekOrigin.Current:
                {
                    _position += offset;
                    break;
                }
            case SeekOrigin.End:
                {
                    _position = _length + offset;
                    break;
                }
        }
        if (_position < 0 || _position > _length)
        {
            var after = _position;
            _position = before;
            throw new InvalidOperationException($"Cannot seek to before the beginning or past the end of the stream! Went from {before} to {after}");
        }
        return _position;
    }

    public override void SetLength(long value)
    {
        throw new NotImplementedException();
    }

    public override void Write(byte[] buffer, int offset, int count)
    {
        throw new NotImplementedException();
    }
}


public class HttpZipArchive : BaseZipArchive
{
    public Uri Url;
    HttpClient? localClient = null;

    public HttpZipArchive(string url, HttpClient? httpClient = null, DecryptionConfigurations? decryptionConfigs = null) : this(new Uri(url), httpClient, decryptionConfigs) { }

    public HttpZipArchive(Uri url, HttpClient? httpClient = null, DecryptionConfigurations? decryptionConfigs = null) : base(decryptionConfigs)
    {
        Url = url;
        localClient = httpClient;
        ExtractInitialMetadata();
    }

    public override Stream OpenArchiveStream() => new BufferedStream(new HttpStream(Url, localClient));

    public override Stream OpenStream(string name) => OpenStreamIsolated(name);
}

#endregion


public class DirectoryArchive : IMZPeakArchiveStorage
{
    public string Path;
    List<string> fileNames;
    FileIndex fileIndex;
    public DecryptionConfigurations DecryptionConfigurations { get; set; }

    public DirectoryArchive(string path, DecryptionConfigurations? decryptionConfigurations = null)
    {
        Path = path;
        fileNames = new List<string>();
        fileIndex = new FileIndex();
        DecryptionConfigurations = decryptionConfigurations ?? new();
        ExtractInitialMetadata();
    }

    public FileIndex FileIndex() => fileIndex;

    public List<string> FileNames() => fileNames;

    public Stream OpenStream(string name)
    {
        var pathOf = System.IO.Path.Join(Path, name);
        if (!File.Exists(pathOf))
            throw new FileNotFoundException(name);
        return new FileStream(pathOf, FileMode.Open);
    }

    void ExtractInitialMetadata()
    {
        List<string> fileNames = [];
        FileIndex? fileIndex = null;

        foreach (var entry in Directory.EnumerateFileSystemEntries(Path))
        {
            if (!File.Exists(entry)) continue;
            fileNames.Add(entry);
            var fName = System.IO.Path.GetFileName(entry);
            if (fName == Storage.FileIndex.FILE_NAME)
            {
                using (var stream = new StreamReader(File.Open(entry, FileMode.Open)))
                {
                    var indexJson = stream.ReadToEnd();
                    fileIndex = JsonSerializer.Deserialize<FileIndex>(indexJson);

                    if (fileIndex == null)
                    {
                        throw new InvalidDataException("Index JSON file did not deserialize successfully");
                    }
                }
            }
        }
        this.fileNames = fileNames;
        if (fileIndex == null)
            throw new FileNotFoundException("Index JSON file not found");
        this.fileIndex = fileIndex;
    }

    public virtual void Dispose()
    { }
}


public class SHA512HashingStream : Stream, IDisposable
{
    Stream Stream;
    SHA512 Context;
    SHA512? SaltedContext;
    byte[]? Salt;

    string? _Checksum;
    byte[]? _Digest;
    string? _SaltedChecksum;

    public SHA512HashingStream(Stream stream)
    {
        Context = SHA512.Create();
        SaltedContext = null;
        Salt = null;
        Stream = stream;
        _Checksum = null;
        _Digest = null;
    }

    public void SetSalt(byte[] salt)
    {
        SaltedContext = SHA512.Create();
        SaltedContext.TransformBlock(salt, 0, salt.Length, null, 0);
        Salt = salt;
    }

    public SHA512HashingStream(Stream stream, byte[] salt) : this(stream)
    {
        SetSalt(salt);
    }

    public string? Checksum => _Checksum;

    public byte[]? Digest => _Digest;

    public string? SaltedChecksum => _SaltedChecksum;

    public override bool CanRead => Stream.CanRead;

    public override bool CanSeek => false;

    public override bool CanWrite => Stream.CanWrite;

    public override long Length => Stream.Length;

    public override long Position
    {
        get => Stream.Position;
        set => Stream.Position = value;
    }

    public override void Flush()
    {
        Stream.Flush();
    }

    public override int Read(byte[] buffer, int offset, int count)
    {
        Context.TransformBlock(buffer, 0, count, null, 0);
        return Stream.Read(buffer, offset, count);
    }

    public override long Seek(long offset, SeekOrigin origin)
    {
        return Stream.Seek(offset, origin);
    }

    public override void SetLength(long value)
    {
        Stream.SetLength(value);
    }

    public override void Write(byte[] buffer, int offset, int count)
    {
        Context.TransformBlock(buffer, 0, count, null, 0);
        if (SaltedContext != null) SaltedContext.TransformBlock(buffer, 0, count, null, 0);
        Stream.Write(buffer, offset, count);
    }

    public override void Close()
    {
        if (_Checksum != null) return;
        Stream.Close();
        Context.TransformFinalBlock(System.Array.Empty<byte>(), 0, 0);
        if (Context.Hash != null)
        {
            _Digest = Context.Hash;
            _Checksum = BitConverter.ToString(Context.Hash).Replace("-", "").ToLower();
        }
        Context.Dispose();
        if (SaltedContext != null)
        {
            SaltedContext.TransformFinalBlock(System.Array.Empty<byte>(), 0, 0);
            if (SaltedContext.Hash != null)
                _SaltedChecksum = BitConverter.ToString(SaltedContext.Hash).Replace("-", "").ToLower();
        }
    }

    protected override void Dispose(bool disposing)
    {
        Close();
    }

    void IDisposable.Dispose()
    {
        Close();
    }
}


public interface IMZPeakArchiveWriter : IDisposable
{
    internal static ILogger? Logger = null;

    public SHA512HashingStream OpenStream(FileIndexEntry indexEntry);

    public void CloseStream(SHA512HashingStream stream, FileIndexEntry indexEntry);

    public FileIndex FileIndex();
}


public class DirectoryArchiveWriter : IMZPeakArchiveWriter
{
    public string Path;
    public FileIndex FileIndex;

    public DirectoryArchiveWriter(string path)
    {
        Path = path;
        FileIndex = new();
    }

    void IDisposable.Dispose()
    {
        var path = System.IO.Path.Join(Path, FileIndex.FILE_NAME);
        using (var stream = File.Create(path))
        {
            var payload = JsonSerializer.Serialize(FileIndex, options: new JsonSerializerOptions() { WriteIndented = true });
            var bytesOf = new UTF8Encoding().GetBytes(payload);
            stream.Write(bytesOf);
        }
    }

    public SHA512HashingStream OpenStream(FileIndexEntry indexEntry)
    {
        var path = System.IO.Path.Join(Path, indexEntry.Name);
        FileIndex.Files.Add(indexEntry);
        return new SHA512HashingStream(File.Create(path));
    }

    FileIndex IMZPeakArchiveWriter.FileIndex()
    {
        return FileIndex;
    }

    public void CloseStream(SHA512HashingStream stream, FileIndexEntry indexEntry)
    {
        stream.Close();
        indexEntry.Checksum = stream.Checksum;
    }
}


public class ZipStreamArchiveWriter<T> : IMZPeakArchiveWriter where T : Stream
{
    ZipArchive Archive;
    T OuterStream;
    SHA512HashingStream? CurrentStream;
    ZipArchiveEntry? CurrentEntry;
    FileIndexEntry? CurrentIndexEntry;
    long LastStart;
    public FileIndex FileIndex;

    public ZipStreamArchiveWriter(T stream)
    {
        OuterStream = stream;
        Archive = new(OuterStream, ZipArchiveMode.Create, true, System.Text.Encoding.UTF8);
        CurrentStream = null;
        CurrentEntry = null;
        LastStart = 0;
        FileIndex = new();
    }

    void CloseCurrent()
    {
        if (CurrentStream != null)
        {
            IMZPeakArchiveWriter.Logger?.LogDebug($"Closing current stream for {CurrentEntry}");
            if (CurrentIndexEntry != null && CurrentIndexEntry.Checksum == null)
            {
                CurrentStream.Close();
                CurrentIndexEntry.Checksum = CurrentStream.Checksum;
            }
            else
            {
                CurrentStream.Close();
            }
            IMZPeakArchiveWriter.Logger?.LogDebug($"{(OuterStream.Position - LastStart) / 1000000.0} MB written");
            CurrentStream = null;
            CurrentEntry = null;
            CurrentIndexEntry = null;
        }
    }

    void IDisposable.Dispose()
    {
        CloseCurrent();
        var entry = Archive.CreateEntry(FileIndex.FILE_NAME, CompressionLevel.NoCompression);
        using (var stream = entry.Open())
        {
            IMZPeakArchiveWriter.Logger?.LogDebug("Writing file index");
            var payload = JsonSerializer.Serialize(FileIndex, options: new JsonSerializerOptions() { WriteIndented = true });
            var bytesOf = new UTF8Encoding().GetBytes(payload);
            stream.Write(bytesOf);
        }
        IMZPeakArchiveWriter.Logger?.LogDebug("Closing ZIP archive");
        Archive.Dispose();
    }

    public SHA512HashingStream OpenStream(FileIndexEntry indexEntry)
    {
        CloseCurrent();
        IMZPeakArchiveWriter.Logger?.LogDebug($"Opening {indexEntry}");
        var entry = Archive.CreateEntry(indexEntry.Name, CompressionLevel.NoCompression);
        LastStart = OuterStream.Position;
        CurrentStream = new SHA512HashingStream(entry.Open());
        CurrentEntry = entry;
        CurrentIndexEntry = indexEntry;
        FileIndex.Files.Add(indexEntry);
        return CurrentStream;
    }

    FileIndex IMZPeakArchiveWriter.FileIndex() => FileIndex;

    public void CloseStream(SHA512HashingStream stream, FileIndexEntry indexEntry)
    {
        if (CurrentStream != stream || indexEntry != CurrentIndexEntry)
            throw new InvalidOperationException("Attempting to close a stream out of order. ZipStreamArchiveWriter cannot write more than one stream at a time!");
        CloseCurrent();
    }
}

#region Verification

public class SignatureVerificationException : Exception
{
    public SignatureVerificationException(string message) : base(message) { }
    public SignatureVerificationException(string message, Exception inner) : base(message, inner) { }
}


public class SegmentSignature
{
    public required string FileName { get; set; }
    public int RowGroup { get; set; }
    public int Column { get; set; }
    public string? Path { get; set; }
    public ulong Offset { get; set; }
    public ulong Length { get; set; }

    /// <summary>
    /// The SHA-512 digest of the chunk's bytes, potentially signed in Cryptographic Messaging Syntax (CMS) ASN.1 DER
    /// using the provider's private key.
    /// </summary>
    public required byte[] Signature { get; set; }

    /// <summary>
    /// Whether <see cref="Signature"/> is a CMS SignedData envelope rather than a bare digest.
    /// This is not part of the Arrow serialization.
    /// </summary>
    public bool Signed { get; set; }

    const string OidData = "1.2.840.113549.1.7.1";
    const string OidSignedData = "1.2.840.113549.1.7.2";
    const string OidContentTypeAttr = "1.2.840.113549.1.9.3";
    const string OidMessageDigestAttr = "1.2.840.113549.1.9.4";
    const string OidSigningTimeAttr = "1.2.840.113549.1.9.5";
    const string OidSha512 = "2.16.840.1.101.3.4.2.3";
    const string OidEd25519 = "1.3.101.112";

    static readonly Asn1Tag ContextTag0 = new(TagClass.ContextSpecific, 0, true);
    static readonly Asn1Tag ContextTag1 = new(TagClass.ContextSpecific, 1, true);

    static void WriteAlgorithmIdentifier(AsnWriter writer, string oid)
    {
        // Parameters absent
        using (writer.PushSequence())
            writer.WriteObjectIdentifier(oid);
    }

    static void WriteAttribute(AsnWriter writer, string oid, Action<AsnWriter> writeValue)
    {
        using (writer.PushSequence())
        {
            writer.WriteObjectIdentifier(oid);
            using (writer.PushSetOf())
                writeValue(writer);
        }
    }

    /// <summary>
    /// Sign the SHA-512 digest in <see cref="Signature"/> with an Ed25519 private key, replacing it with a
    /// detached CMS SignedData (DER) that embeds <paramref name="certificate"/>.
    /// </summary>
    /// <param name="privateKey">The Ed25519 private key to sign with</param>
    /// <param name="certificate">The certificate holding the matching public key</param>
    /// <returns>The DER-encoded CMS ContentInfo, which is also stored in <see cref="Signature"/></returns>
    /// <exception cref="InvalidOperationException">If this segment is already signed</exception>
    public byte[] SignWith(Ed25519PrivateKeyParameters privateKey, X509Certificate2 certificate, List<X509Certificate2>? additionalCertificates = null)
    {
        if (Signed)
            throw new InvalidOperationException($"Cannot sign {FileName} row group {RowGroup} column {Column}, it is already signed");

        // First, prepare the signed attributes. These and their signature are stored together so we can
        // verify they're linked with the files and the private key.
        var attrWriter = new AsnWriter(AsnEncodingRules.DER);
        using (attrWriter.PushSetOf())
        {
            WriteAttribute(attrWriter, OidContentTypeAttr, w => w.WriteObjectIdentifier(OidData));
            // UTCTime has no fractional seconds, so this is truncated to whole seconds
            WriteAttribute(attrWriter, OidSigningTimeAttr, w => w.WriteUtcTime(DateTimeOffset.UtcNow));
            WriteAttribute(attrWriter, OidMessageDigestAttr, w => w.WriteOctetString(Signature));
        }

        // The signature covers the attributes encoded with the universal SET tag (0x31), but they are
        // stored as [0] IMPLICIT (0xA0) inside SignerInfo, per RFC 5652 section 5.4
        var signedAttrs = attrWriter.Encode();
        var signer = new Ed25519Signer();
        signer.Init(true, privateKey);
        signer.BlockUpdate(signedAttrs, 0, signedAttrs.Length);
        var signature = signer.GenerateSignature();

        var implicitAttrs = (byte[])signedAttrs.Clone();
        implicitAttrs[0] = 0xA0;

        var writer = new AsnWriter(AsnEncodingRules.DER);
        // ContentInfo
        using (writer.PushSequence())
        {
            writer.WriteObjectIdentifier(OidSignedData);
            // [0] EXPLICIT SignedData
            using (writer.PushSequence(ContextTag0))
            using (writer.PushSequence())
            {
                writer.WriteInteger(1);
                using (writer.PushSetOf())
                    WriteAlgorithmIdentifier(writer, OidSha512);
                // EncapsulatedContentInfo with the content absent, a detached signature
                using (writer.PushSequence())
                    writer.WriteObjectIdentifier(OidData);
                // [0] IMPLICIT certificates
                using (writer.PushSetOf(ContextTag0))
                    writer.WriteEncodedValue(certificate.RawData);
                // SignerInfos
                using (writer.PushSetOf())
                using (writer.PushSequence())
                {
                    writer.WriteInteger(1);
                    // IssuerAndSerialNumber
                    using (writer.PushSequence())
                    {
                        writer.WriteEncodedValue(certificate.IssuerName.RawData);
                        writer.WriteInteger(certificate.SerialNumberBytes.Span);
                    }
                    WriteAlgorithmIdentifier(writer, OidSha512);
                    writer.WriteEncodedValue(implicitAttrs);
                    WriteAlgorithmIdentifier(writer, OidEd25519);
                    writer.WriteOctetString(signature);
                }
            }
        }

        Signature = writer.Encode();
        Signed = true;
        return Signature;
    }

    static ReadOnlyMemory<byte> SingleAttribute(List<(string Oid, List<ReadOnlyMemory<byte>> Values)> attrs, string oid)
    {
        var matches = attrs.Where(a => a.Oid == oid).ToList();
        if (matches.Count != 1 || matches[0].Values.Count != 1)
            throw new SignatureVerificationException($"expected exactly one {oid} attribute value");
        return matches[0].Values[0];
    }

    /// <summary>
    /// Verify the CMS SignedData in <see cref="Signature"/> was produced by the private key
    /// of its embedded certificate over <paramref name="digest"/>.
    /// </summary>
    /// <param name="digest">The SHA-512 digest of the segment's bytes as read from the file</param>
    /// <returns>
    /// The signer's certificate and the claimed signing time, if available. These can be used to check
    /// if the certificate was valid when it was claimed to be used, and/or if it had been revoked.
    /// </returns>
    /// <exception cref="InvalidOperationException">If this segment is not signed</exception>
    /// <exception cref="SignatureVerificationException">If the envelope is malformed or does not verify</exception>
    public (X509Certificate2 Certificate, List<X509Certificate2>, DateTimeOffset? SigningTime) VerifyAgainst(byte[] digest)
    {
        if (!Signed)
            throw new InvalidOperationException("Cannot verify an unsigned segment");
        try
        {
            return VerifySignature(digest);
        }
        catch (Exception e) when (e is AsnContentException || e is CryptographicException)
        {
            throw new SignatureVerificationException($"malformed signature: {e.Message}", e);
        }
    }

    (X509Certificate2 Certificate, List<X509Certificate2>, DateTimeOffset? SigningTime) VerifySignature(byte[] digest)
    {
        var contentInfo = new AsnReader(Signature, AsnEncodingRules.BER).ReadSequence();
        if (contentInfo.ReadObjectIdentifier() != OidSignedData)
            throw new SignatureVerificationException("not a SignedData");
        var signedData = contentInfo.ReadSequence(ContextTag0).ReadSequence();

        // version and digestAlgorithms
        signedData.ReadInteger();
        signedData.ReadSetOf();

        var encapContentInfo = signedData.ReadSequence();
        encapContentInfo.ReadObjectIdentifier();
        if (encapContentInfo.HasData)
            throw new SignatureVerificationException("expected a detached signature");

        List<X509Certificate2> certificates = [];
        if (signedData.PeekTag().HasSameClassAndValue(ContextTag0))
        {
            var certificateSet = signedData.ReadSetOf(ContextTag0);
            while (certificateSet.HasData)
            {
                // Only plain certificates, not the other CertificateChoices which are context-tagged
                var isCertificate = certificateSet.PeekTag().HasSameClassAndValue(Asn1Tag.Sequence);
                var raw = certificateSet.ReadEncodedValue();
                if (isCertificate)
                    certificates.Add(X509CertificateLoader.LoadCertificate(raw.ToArray()));
            }
        }
        if (signedData.PeekTag().HasSameClassAndValue(ContextTag1))
            signedData.ReadEncodedValue();

        var signerInfos = signedData.ReadSetOf();
        var signerInfo = signerInfos.ReadSequence();
        if (signerInfos.HasData)
            throw new SignatureVerificationException("expected exactly one signer");

        signerInfo.ReadInteger();

        // Locate the signer certificate by issuer + serial
        if (!signerInfo.PeekTag().HasSameClassAndValue(Asn1Tag.Sequence))
            throw new SignatureVerificationException("unsupported signer identifier");
        var sid = signerInfo.ReadSequence();
        var wantIssuer = sid.ReadEncodedValue();
        var wantSerial = sid.ReadIntegerBytes();

        // Check algorithms match expectations
        if (signerInfo.ReadSequence().ReadObjectIdentifier() != OidSha512)
            throw new SignatureVerificationException("digest algorithm must be SHA-512");

        if (!signerInfo.PeekTag().HasSameClassAndValue(ContextTag0))
            throw new SignatureVerificationException("signed attributes are required");
        var rawAttrs = signerInfo.ReadEncodedValue().ToArray();

        var signatureAlgorithm = signerInfo.ReadSequence();
        if (signatureAlgorithm.ReadObjectIdentifier() != OidEd25519 || signatureAlgorithm.HasData)
            throw new SignatureVerificationException("signature algorithm must be Ed25519 with absent parameters");
        var signature = signerInfo.ReadOctetString();

        List<X509Certificate2> certificateIntermediates = [];
        X509Certificate2? certificate = null;
        foreach (var c in certificates)
        {
            if (c.IssuerName.RawData.AsSpan() == wantIssuer.Span && c.SerialNumberBytes.Span == wantSerial.Span)
                certificate = c;
            else
                certificateIntermediates.Add(c);
        }
        if (certificate == null) throw new SignatureVerificationException("message does not contain a certificate to retrieve a public key from");

        var publicKeyBytes = certificate.GetPublicKey();
        if (certificate.PublicKey.Oid.Value != OidEd25519 || publicKeyBytes.Length != Ed25519PublicKeyParameters.KeySize)
            throw new SignatureVerificationException("signer key is not Ed25519");
        var publicKey = new Ed25519PublicKeyParameters(publicKeyBytes, 0);

        // Stored bytes are [0] IMPLICIT (0xA0); the signature covers them as a universal SET (0x31).
        // Swap only the tag byte, the length and contents are identical, and we must use the original
        // bytes, not a re-encoding. This is per RFC 5652 section 5.4
        if (rawAttrs[0] != 0xA0)
            throw new SignatureVerificationException("unexpected signed attributes tag");
        var toVerify = (byte[])rawAttrs.Clone();
        toVerify[0] = 0x31;

        var verifier = new Ed25519Signer();
        verifier.Init(false, publicKey);
        verifier.BlockUpdate(toVerify, 0, toVerify.Length);
        if (!verifier.VerifySignature(signature))
            throw new SignatureVerificationException("signature does not match signed attributes");

        // Check the attributes now that they are authenticated
        List<(string Oid, List<ReadOnlyMemory<byte>> Values)> attrs = [];
        var attrSet = new AsnReader(rawAttrs, AsnEncodingRules.BER).ReadSetOf(ContextTag0);
        while (attrSet.HasData)
        {
            var attr = attrSet.ReadSequence();
            var oid = attr.ReadObjectIdentifier();
            var valueSet = attr.ReadSetOf();
            List<ReadOnlyMemory<byte>> values = [];
            while (valueSet.HasData)
                values.Add(valueSet.ReadEncodedValue());
            attrs.Add((oid, values));
        }

        var contentType = new AsnReader(SingleAttribute(attrs, OidContentTypeAttr), AsnEncodingRules.BER).ReadObjectIdentifier();
        if (contentType != OidData)
            throw new SignatureVerificationException("content-type attribute must be id-data");

        var claimedDigest = new AsnReader(SingleAttribute(attrs, OidMessageDigestAttr), AsnEncodingRules.BER).ReadOctetString();
        if (!CryptographicOperations.FixedTimeEquals(digest, claimedDigest))
            throw new SignatureVerificationException("content does not match message-digest");

        DateTimeOffset? signingTime = null;
        var signingTimeAttr = attrs.FirstOrDefault(a => a.Oid == OidSigningTimeAttr);
        if (signingTimeAttr.Values != null && signingTimeAttr.Values.Count > 0)
        {
            var timeReader = new AsnReader(signingTimeAttr.Values[0], AsnEncodingRules.BER);
            signingTime = timeReader.PeekTag().HasSameClassAndValue(Asn1Tag.UtcTime)
                ? timeReader.ReadUtcTime()
                : timeReader.ReadGeneralizedTime();
        }
        return (certificate, certificateIntermediates, signingTime);
    }

    public static List<SegmentSignature> ChecksumParquet(Stream stream, string fileName)
    {
        List<SegmentSignature> chunks = [];

        using (var managedStream = new ManagedRandomAccessFile(stream, true))
        {
            var reader = new ParquetFileReader(managedStream);
            var meta = reader.FileMetaData;
            for (var rowGroupIndex = 0; rowGroupIndex < meta.NumRowGroups; rowGroupIndex++)
            {
                using (var rg = reader.RowGroup(rowGroupIndex))
                {
                    for (var colIndex = 0; colIndex < meta.NumColumns; colIndex++)
                    {
                        using (var col = rg.MetaData.GetColumnChunkMetaData(colIndex))
                        {
                            var offset = col.FileOffset;
                            var length = col.TotalCompressedSize;
                            var buf = new byte[length];
                            stream.Seek(offset, SeekOrigin.Begin);
                            stream.ReadExactly(buf);
                            var digest = SHA512.HashData(buf);
                            var chunk = new SegmentSignature
                            {
                                Column = colIndex,
                                Signature = digest,
                                FileName = fileName,
                                Length = (ulong)length,
                                Offset = (ulong)offset,
                                Path = meta.Schema.Column(colIndex).Path.ToDotString(),
                                RowGroup = rowGroupIndex
                            };
                            chunks.Add(chunk);
                        }

                    }
                }
            }
        }
        return chunks;
    }

    public static SegmentSignature ChecksumStream(Stream stream, string fileName)
    {
        Memory<byte> buffer = new(new byte[16.PowerOfTwo()]);
        var total = 0;
        byte[]? digest = null;
        using (var wrapper = new SHA512HashingStream(stream))
        {
            while (true)
            {
                var z = wrapper.Read(buffer.Span);
                if (z == 0) break;
                total += z;
            }
            wrapper.Close();
            digest = wrapper.Digest;
        }
        if (digest == null) throw new InvalidOperationException("Failed to generate stream digest");
        return new SegmentSignature()
        {
            FileName = fileName,
            Signature = digest,
            Offset = 0,
            Length = (ulong)total,
        };
    }

    public static List<SegmentSignature> FromArrow(RecordBatch batch)
    {
        List<SegmentSignature> chunks = [];
        var fileNames = Compute.Compute.GetStrings(batch.Column("filename"));
        var rowGroups = Compute.Compute.CastInt32(batch.Column("row_group"));
        var columns = Compute.Compute.CastInt32(batch.Column("column"));
        var paths = Compute.Compute.GetStrings(batch.Column("path"));
        var offsets = Compute.Compute.CastUInt64(batch.Column("offset"));
        var lengths = Compute.Compute.CastUInt64(batch.Column("length"));
        var signatures = Compute.Compute.GetBytes(batch.Column("signature"));

        for (var i = 0; i < batch.Length; i++)
        {
            var chunk = new SegmentSignature
            {
                Column = columns.Values[i],
                Signature = signatures[i] ?? [],
                FileName = fileNames[i] ?? "",
                Length = lengths.Values[i],
                Offset = offsets.Values[i],
                Path = paths[i] ?? "",
                RowGroup = rowGroups.Values[i],
                // Serialization only happens after signing
                Signed = true,
            };
            chunks.Add(chunk);
        }

        return chunks;
    }

    public static RecordBatch ToArrow(IReadOnlyList<SegmentSignature> chunks)
    {
        List<Field> columns = [
            new Field("filename", new StringType(), false),
            new Field("row_group", new UInt64Type(), false),
            new Field("column", new UInt64Type(), false),
            new Field("path", new StringType(), false),
            new Field("offset", new UInt64Type(), false),
            new Field("length", new UInt64Type(), false),
            new Field("signature", new BinaryType(), false),
        ];

        var fileNameBuilder = new StringArray.Builder();
        var rowGroupBuilder = new UInt64Array.Builder();
        var columnBuilder = new UInt64Array.Builder();
        var pathBuilder = new StringArray.Builder();
        var offsetBuilder = new UInt64Array.Builder();
        var lengthBuilder = new UInt64Array.Builder();
        var signatureBuilder = new BinaryArray.Builder();

        foreach (var chunk in chunks)
        {
            fileNameBuilder.Append(chunk.FileName);
            rowGroupBuilder.Append((ulong)chunk.RowGroup);
            columnBuilder.Append((ulong)chunk.Column);
            pathBuilder.Append(chunk.Path);
            offsetBuilder.Append(chunk.Offset);
            lengthBuilder.Append(chunk.Length);
            signatureBuilder.Append(new ReadOnlySpan<byte>(chunk.Signature));
        }

        var schema = new Schema(columns, []);
        var batch = new RecordBatch(
            schema,
            [
                fileNameBuilder.Build(),
                rowGroupBuilder.Build(),
                columnBuilder.Build(),
                pathBuilder.Build(),
                offsetBuilder.Build(),
                lengthBuilder.Build(),
                signatureBuilder.Build()
            ],
            chunks.Count
        );
        return batch;
    }

}

#endregion