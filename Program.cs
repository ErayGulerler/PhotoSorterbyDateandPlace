using IoDirectory = System.IO.Directory;
using MetaDirectory = MetadataExtractor.Directory;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.IO.Compression;
using System.Linq;
using System.Net.Http;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using MetadataExtractor;
using MetadataExtractor.Formats.Exif;
using MetadataExtractor.Formats.Jpeg;
using MetadataExtractor.Formats.Png;

#if NET7_0_OR_GREATER
using System.Formats.Tar;
#endif

public class Program
{
    
    private static readonly string InputRoot = @"C:\PhotoTest\Incoming";
    private static readonly string OutputRoot = @"C:\PhotoTest\Sorted";
    private static readonly bool MoveFilesInsteadOfCopy = false;

    
    private static readonly bool UseDateThenPlaceLayout = true;

    
    private static readonly HashSet<string> PhotoExts = new(StringComparer.OrdinalIgnoreCase)
    {
        ".jpg", ".jpeg", ".png"
        
    };

    private static readonly HashSet<string> ArchiveExts = new(StringComparer.OrdinalIgnoreCase)
    {
        ".zip", ".tar"
        
    };

    
    private static readonly Channel<string> WorkQueue = Channel.CreateUnbounded<string>(
        new UnboundedChannelOptions { SingleReader = true, SingleWriter = false });

    private static readonly ConcurrentDictionary<string, bool> SeenRecently = new(); // anti-spam for watcher bursts

    public static async Task Main()
    {
        IoDirectory.CreateDirectory(InputRoot);
        IoDirectory.CreateDirectory(OutputRoot);

        Console.WriteLine("=== Photo Sorter / Monitor ===");
        Console.WriteLine($"Input : {InputRoot}");
        Console.WriteLine($"Output: {OutputRoot}");
        Console.WriteLine();

        using var cts = new CancellationTokenSource();

        var geocoder = new NominatimReverseGeocoder(
            cacheFilePath: Path.Combine(OutputRoot, "_geoCache.json"),
            userAgent: "StudentPhotoSorter/1.0 (contact: you@example.com)"
        );

        
        _ = Task.Run(() => InitialScanAsync(InputRoot, cts.Token));

        //start worker
        var workerTask = Task.Run(() => WorkerLoopAsync(geocoder, cts.Token));

       
        using var watcher = CreateWatcher(InputRoot);
        watcher.Created += (_, e) => Enqueue(e.FullPath);
        watcher.Changed += (_, e) => Enqueue(e.FullPath);
        watcher.Renamed += (_, e) => Enqueue(e.FullPath);
        watcher.EnableRaisingEvents = true;

        Console.WriteLine("Watching... Press ENTER to stop.");
        Console.ReadLine();

        cts.Cancel();
        WorkQueue.Writer.TryComplete();

        try { await workerTask; } catch { /* ignore */ }
        Console.WriteLine("Stopped.");
    }

    private static FileSystemWatcher CreateWatcher(string path)
    {
        var w = new FileSystemWatcher(path)
        {
            IncludeSubdirectories = true,
            NotifyFilter = NotifyFilters.FileName | NotifyFilters.LastWrite | NotifyFilters.CreationTime,
            Filter = "*.*"
        };
        return w;
    }

    private static void Enqueue(string path)
    {
        
        try
        {
            var info = new FileInfo(path);
            var key = $"{path}|{info.LastWriteTimeUtc.Ticks}";
            if (!SeenRecently.TryAdd(key, true)) return;

            _ = Task.Run(async () =>
            {
                await Task.Delay(500); 
                WorkQueue.Writer.TryWrite(path);

                
                await Task.Delay(30_000);
                SeenRecently.TryRemove(key, out _);
            });
        }
        catch
        {
            
            WorkQueue.Writer.TryWrite(path);
        }
    }

    private static async Task InitialScanAsync(string root, CancellationToken ct)
    {
        try
        {
            foreach (var file in IoDirectory.EnumerateFiles(root, "*.*", SearchOption.AllDirectories))
            {
                if (ct.IsCancellationRequested) break;
                WorkQueue.Writer.TryWrite(file);
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine($"[Scan] Error: {ex.Message}");
        }

        await Task.CompletedTask;
    }

    private static async Task WorkerLoopAsync(NominatimReverseGeocoder geocoder, CancellationToken ct)
    {
        while (await WorkQueue.Reader.WaitToReadAsync(ct))
        {
            while (WorkQueue.Reader.TryRead(out var path))
            {
                if (ct.IsCancellationRequested) return;

                try
                {
                    if (!File.Exists(path)) continue;

                    var ext = Path.GetExtension(path);
                    var fileName = Path.GetFileName(path);

                    if (IsArchive(path))
                    {
                        Console.WriteLine($"[Archive] {fileName}");
                        await ProcessArchiveAsync(path, geocoder, ct);
                    }
                    else if (PhotoExts.Contains(ext))
                    {
                        Console.WriteLine($"[Photo] {fileName}");
                        await ProcessPhotoFileAsync(path, geocoder, ct);
                    }
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[Error] {Path.GetFileName(path)}: {ex.Message}");
                }
            }
        }
    }

    private static bool IsArchive(string path)
    {
        var ext = Path.GetExtension(path);
        if (ArchiveExts.Contains(ext)) return true;

        
        var name = Path.GetFileName(path);
        if (name.EndsWith(".tar.gz", StringComparison.OrdinalIgnoreCase)) return true;

        return false;
    }

    private static async Task ProcessPhotoFileAsync(string path, NominatimReverseGeocoder geocoder, CancellationToken ct)
    {
        
        using var fs = await TryOpenReadAsync(path, ct);
        if (fs == null) return;

        
        var meta = PhotoMetadata.ReadFromStream(fs, fallbackFileTimeUtc: File.GetLastWriteTimeUtc(path));

        var place = await geocoder.GetPlaceAsync(meta.Latitude, meta.Longitude, ct);

        var destPath = BuildDestinationPath(
            OutputRoot,
            meta.TakenUtc,
            place.Country,
            place.City,
            Path.GetFileName(path)
        );

        await CopyOrMoveAsync(path, destPath, MoveFilesInsteadOfCopy, ct);
    }

    private static async Task ProcessArchiveAsync(string archivePath, NominatimReverseGeocoder geocoder, CancellationToken ct)
    {
        var name = Path.GetFileName(archivePath);

        if (name.EndsWith(".zip", StringComparison.OrdinalIgnoreCase))
        {
            using var zip = ZipFile.OpenRead(archivePath);

            foreach (var entry in zip.Entries)
            {
                if (ct.IsCancellationRequested) return;
                if (string.IsNullOrWhiteSpace(entry.Name)) continue; // directory entry

                var ext = Path.GetExtension(entry.Name);
                if (!PhotoExts.Contains(ext)) continue;

                using var entryStream = entry.Open();
                await ProcessPhotoStreamAsync(
                    entryStream,
                    entry.Name,
                    fallbackUtc: File.GetLastWriteTimeUtc(archivePath),
                    geocoder,
                    ct
                );
            }
            return;
        }

#if NET7_0_OR_GREATER
        // TAR or TAR.GZ
        if (name.EndsWith(".tar", StringComparison.OrdinalIgnoreCase) || name.EndsWith(".tar.gz", StringComparison.OrdinalIgnoreCase))
        {
            Stream baseStream = File.OpenRead(archivePath);
            if (name.EndsWith(".tar.gz", StringComparison.OrdinalIgnoreCase))
                baseStream = new GZipStream(baseStream, CompressionMode.Decompress);

            using (baseStream)
            using (var reader = new TarReader(baseStream))
            {
                TarEntry? entry;
                while ((entry = reader.GetNextEntry()) != null)
                {
                    if (ct.IsCancellationRequested) return;
                    if (entry.EntryType is TarEntryType.Directory) continue;
                    if (entry.DataStream == null) continue;

                    var entryName = entry.Name ?? "unknown";
                    var ext = Path.GetExtension(entryName);
                    if (!PhotoExts.Contains(ext)) continue;

                    await ProcessPhotoStreamAsync(
                        entry.DataStream,
                        entryName,
                        fallbackUtc: File.GetLastWriteTimeUtc(archivePath),
                        geocoder,
                        ct
                    );
                }
            }
        }
#else
        Console.WriteLine("[Warn] TAR requires .NET 7+ (System.Formats.Tar).");
#endif
    }

    private static async Task ProcessPhotoStreamAsync(
        Stream input,
        string originalName,
        DateTime fallbackUtc,
        NominatimReverseGeocoder geocoder,
        CancellationToken ct)
    {
        
        using var ms = new MemoryStream();
        await input.CopyToAsync(ms, ct);
        ms.Position = 0;

        var meta = PhotoMetadata.ReadFromStream(ms, fallbackUtc);

        var place = await geocoder.GetPlaceAsync(meta.Latitude, meta.Longitude, ct);

        var safeName = SanitizeFileName(Path.GetFileName(originalName));
        var destPath = BuildDestinationPath(OutputRoot, meta.TakenUtc, place.Country, place.City, safeName);

        IoDirectory.CreateDirectory(Path.GetDirectoryName(destPath)!);

        
        destPath = EnsureUniquePath(destPath);
        ms.Position = 0;
        await File.WriteAllBytesAsync(destPath, ms.ToArray(), ct);
    }

    private static string BuildDestinationPath(string outputRoot, DateTime takenUtc, string? country, string? city, string fileName)
    {
        var local = takenUtc.ToLocalTime();
        var yyyy = local.Year.ToString("0000");
        var mm = local.Month.ToString("00");
        var dd = local.Day.ToString("00");

        country = string.IsNullOrWhiteSpace(country) ? "UnknownCountry" : SanitizeFolderName(country);
        city = string.IsNullOrWhiteSpace(city) ? "UnknownCity" : SanitizeFolderName(city);

        if (UseDateThenPlaceLayout)
        {
            // YYYY/MM/DD/Country/City/file
            return Path.Combine(outputRoot, yyyy, mm, dd, country, city, fileName);
        }
        else
        {
            // Country/City/YYYY/MM/DD/file
            return Path.Combine(outputRoot, country, city, yyyy, mm, dd, fileName);
        }
    }

    private static async Task<FileStream?> TryOpenReadAsync(string path, CancellationToken ct)
    {
        // retry a few times if locked
        for (int i = 0; i < 6; i++)
        {
            ct.ThrowIfCancellationRequested();
            try
            {
                return new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read);
            }
            catch
            {
                await Task.Delay(300, ct);
            }
        }
        return null;
    }

    private static async Task CopyOrMoveAsync(string sourcePath, string destPath, bool move, CancellationToken ct)
    {
        IoDirectory.CreateDirectory(Path.GetDirectoryName(destPath)!);

        destPath = EnsureUniquePath(destPath);

        if (move)
        {
            
            try
            {
                File.Move(sourcePath, destPath);
            }
            catch
            {
                await CopyFileAsync(sourcePath, destPath, ct);
                TryDelete(sourcePath);
            }
        }
        else
        {
            await CopyFileAsync(sourcePath, destPath, ct);
        }
    }

    private static async Task CopyFileAsync(string source, string dest, CancellationToken ct)
    {
        using var src = new FileStream(source, FileMode.Open, FileAccess.Read, FileShare.Read);
        using var dst = new FileStream(dest, FileMode.CreateNew, FileAccess.Write, FileShare.None);
        await src.CopyToAsync(dst, ct);
    }

    private static void TryDelete(string path)
    {
        try { File.Delete(path); } catch { /* ignore */ }
    }

    private static string EnsureUniquePath(string path)
    {
        if (!File.Exists(path)) return path;

        var dir = Path.GetDirectoryName(path)!;
        var name = Path.GetFileNameWithoutExtension(path);
        var ext = Path.GetExtension(path);

        for (int i = 1; i < 10_000; i++)
        {
            var candidate = Path.Combine(dir, $"{name}_{i}{ext}");
            if (!File.Exists(candidate)) return candidate;
        }
        return Path.Combine(dir, $"{name}_{Guid.NewGuid():N}{ext}");
    }

    private static string SanitizeFolderName(string s)
    {
        foreach (var c in Path.GetInvalidFileNameChars())
            s = s.Replace(c, '_');
        return s.Trim();
    }

    private static string SanitizeFileName(string s)
    {
        foreach (var c in Path.GetInvalidFileNameChars())
            s = s.Replace(c, '_');
        return s.Trim();
    }
}

public sealed class PhotoMetadata
{
    public DateTime TakenUtc { get; private set; }
    public double? Latitude { get; private set; }
    public double? Longitude { get; private set; }

    private PhotoMetadata() { }

    public static PhotoMetadata ReadFromStream(Stream stream, DateTime fallbackFileTimeUtc)
    {
        var meta = new PhotoMetadata();

        IReadOnlyList<MetadataExtractor.Directory> directories;
        try
        {
            directories = ImageMetadataReader.ReadMetadata(stream);
        }
        catch
        {
            
            meta.TakenUtc = fallbackFileTimeUtc;
            return meta;
        }

        // Date taken
        var exifSubIfd = directories.OfType<ExifSubIfdDirectory>().FirstOrDefault();

        DateTime? taken = null;

        if (exifSubIfd != null)
        {
            if (exifSubIfd.TryGetDateTime(ExifDirectoryBase.TagDateTimeOriginal, out var dt))
                taken = dt;
            else if (exifSubIfd.TryGetDateTime(ExifDirectoryBase.TagDateTimeDigitized, out dt))
                taken = dt;
            else if (exifSubIfd.TryGetDateTime(ExifDirectoryBase.TagDateTime, out dt))
                taken = dt;
        }

        meta.TakenUtc = (taken ?? fallbackFileTimeUtc).ToUniversalTime();

        meta.TakenUtc = (taken ?? fallbackFileTimeUtc).ToUniversalTime();

        // GPS
        var gps = directories.OfType<GpsDirectory>().FirstOrDefault();
        if (gps != null)
        {
            var lat = gps.GetRationalArray(GpsDirectory.TagLatitude);
            var latRef = gps.GetString(GpsDirectory.TagLatitudeRef);
            var lon = gps.GetRationalArray(GpsDirectory.TagLongitude);
            var lonRef = gps.GetString(GpsDirectory.TagLongitudeRef);

            if (lat != null && lon != null && lat.Length == 3 && lon.Length == 3)
            {
                double ToDeg(MetadataExtractor.Rational[] r) =>
                    r[0].ToDouble() + r[1].ToDouble() / 60.0 + r[2].ToDouble() / 3600.0;

                var la = ToDeg(lat);
                var lo = ToDeg(lon);

                if (string.Equals(latRef, "S", StringComparison.OrdinalIgnoreCase)) la = -la;
                if (string.Equals(lonRef, "W", StringComparison.OrdinalIgnoreCase)) lo = -lo;

                meta.Latitude = la;
                meta.Longitude = lo;
            }
        }



        return meta;
    }
}

public sealed class NominatimReverseGeocoder
{
    private readonly HttpClient _http;
    private readonly string _cacheFilePath;
    private readonly ConcurrentDictionary<string, Place> _cache = new();
    private readonly SemaphoreSlim _rateLock = new(1, 1);
    private DateTime _lastRequestUtc = DateTime.MinValue;

    public NominatimReverseGeocoder(string cacheFilePath, string userAgent)
    {
        _cacheFilePath = cacheFilePath;

        _http = new HttpClient();
        _http.DefaultRequestHeaders.UserAgent.ParseAdd(userAgent);

        LoadCache();
    }

    public async Task<Place> GetPlaceAsync(double? lat, double? lon, CancellationToken ct)
    {
        if (lat == null || lon == null)
            return Place.Unknown;

        
        var key = $"{lat.Value:F4},{lon.Value:F4}";

        if (_cache.TryGetValue(key, out var cached))
            return cached;

        
        await _rateLock.WaitAsync(ct);
        try
        {
            var since = DateTime.UtcNow - _lastRequestUtc;
            if (since < TimeSpan.FromSeconds(1))
                await Task.Delay(TimeSpan.FromSeconds(1) - since, ct);

            _lastRequestUtc = DateTime.UtcNow;

            var url =
                $"https://nominatim.openstreetmap.org/reverse?format=jsonv2&lat={lat.Value.ToString(CultureInfo.InvariantCulture)}&lon={lon.Value.ToString(CultureInfo.InvariantCulture)}&zoom=10&addressdetails=1";

            using var resp = await _http.GetAsync(url, ct);
            resp.EnsureSuccessStatusCode();

            var json = await resp.Content.ReadAsStringAsync(ct);
            var parsed = JsonSerializer.Deserialize<NominatimResponse>(json);

            var country = parsed?.Address?.Country;
            var city = parsed?.Address?.City
                       ?? parsed?.Address?.Town
                       ?? parsed?.Address?.Village
                       ?? parsed?.Address?.Municipality
                       ?? parsed?.Address?.County;

            var place = new Place(country ?? "UnknownCountry", city ?? "UnknownCity");

            _cache[key] = place;
            SaveCache();

            return place;
        }
        catch
        {
            return Place.Unknown;
        }
        finally
        {
            _rateLock.Release();
        }
    }

    private void LoadCache()
    {
        try
        {
            if (!File.Exists(_cacheFilePath)) return;
            var json = File.ReadAllText(_cacheFilePath);
            var dict = JsonSerializer.Deserialize<Dictionary<string, Place>>(json);
            if (dict == null) return;

            foreach (var kv in dict)
                _cache[kv.Key] = kv.Value;
        }
        catch { /* ignore */ }
    }

    private void SaveCache()
    {
        try
        {
            var dict = _cache.ToDictionary(k => k.Key, v => v.Value);
            var json = JsonSerializer.Serialize(dict, new JsonSerializerOptions { WriteIndented = true });
            IoDirectory.CreateDirectory(Path.GetDirectoryName(_cacheFilePath)!);
            File.WriteAllText(_cacheFilePath, json);
        }
        catch { /* ignore */ }
    }

    private sealed class NominatimResponse
    {
        [JsonPropertyName("address")]
        public Address? Address { get; set; }
    }

    private sealed class Address
    {
        [JsonPropertyName("country")]
        public string? Country { get; set; }

        [JsonPropertyName("city")]
        public string? City { get; set; }

        [JsonPropertyName("town")]
        public string? Town { get; set; }

        [JsonPropertyName("village")]
        public string? Village { get; set; }

        [JsonPropertyName("municipality")]
        public string? Municipality { get; set; }

        [JsonPropertyName("county")]
        public string? County { get; set; }
    }
}

public readonly record struct Place(string Country, string City)
{
    public static Place Unknown => new("UnknownCountry", "UnknownCity");
}
