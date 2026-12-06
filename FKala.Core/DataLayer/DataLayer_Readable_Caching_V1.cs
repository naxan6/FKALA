using FKala.Core.DataLayer.Cache;
using FKala.Core.DataLayer.Infrastructure;
using FKala.Core.DataLayers;
using FKala.Core.Helper;
using FKala.Core.Interfaces;
using FKala.Core.KalaQl;
using FKala.Core.Logic;
using FKala.Core.Model;
using Microsoft.Extensions.ObjectPool;
using Microsoft.VisualBasic;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Globalization; // Bereits vorhanden, aber zur Sicherheit
using System.IO; // Hinzugefügt
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.Intrinsics.Arm;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace FKala.Core
{
    public class DataLayer_Readable_Caching_V1 : IDataLayer, IDisposable
    {
        private readonly int FilenameDatePatternLength = "yyyy.MM.dd.dat".Length;
        // Abschlussname einer Tagesdatei: "<measurement><#|_>yyyy-MM-dd.dat"
        private const int DayFileSuffixLength = 15; // "_yyyy-MM-dd.dat"
        public int ReadBuffer { get; private set; } = 131072;
        public int WriteBuffer { get; private set; } = 131072;

        public string DataDirectory { get; init; }
        public string BlacklistDirectory { get; init; }
        public CachingLayer CachingLayer { get; init; }
        public BufferedWriterService BufferedWriterSvc { get; init; }
        public bool ShuttingDown { get; private set; }

        private readonly ConcurrentQueue<string> _insertQueue = new ConcurrentQueue<string>();
        private readonly Task _queueProcessorTask;
        private readonly CancellationTokenSource _cancellationTokenSource = new CancellationTokenSource();
        private readonly SemaphoreSlim _workAvailable = new SemaphoreSlim(0);
        private bool _disposed = false;

        ConcurrentDictionary<string, bool> MeasurementBlacklist = new ConcurrentDictionary<string, bool>();
        ConcurrentDictionary<string, string> LatestEntries = new ConcurrentDictionary<string, string>();

        ConcurrentDictionary<string, byte> CreatedDirectories = new ConcurrentDictionary<string, byte>();
        DefaultObjectPool<StringBuilder> stringBuilderPool = new DefaultObjectPool<StringBuilder>(new StringBuilderPooledObjectPolicy());

        private readonly ConcurrentQueue<DateTime> _processedItemsTimestamps = new ConcurrentQueue<DateTime>();
        private readonly ConcurrentQueue<string> _lastExceptions = new ConcurrentQueue<string>();

        public DataLayer_Readable_Caching_V1(string storagePath) : this(storagePath, 131072, 131072)
        {
        }

        public DataLayer_Readable_Caching_V1(string storagePath, int readBuffer, int writeBuffer)
        {
            // vor BufferedWriterSvc zuweisen: der Dienst und StorageAccess holen den Buffer beim Anlegen
            this.ReadBuffer = readBuffer;
            this.WriteBuffer = writeBuffer;

            storagePath = storagePath.Replace('\\', Path.DirectorySeparatorChar)
                                       .Replace('/', Path.DirectorySeparatorChar);

            this.DataDirectory = Path.Combine(storagePath, "data");
            this.BlacklistDirectory = Path.Combine(storagePath, "blacklist");
            Directory.CreateDirectory(this.DataDirectory);
            Directory.CreateDirectory(this.BlacklistDirectory);
            CachingLayer = new CachingLayer(this, storagePath);
            BufferedWriterSvc = new BufferedWriterService(WriteBuffer, this);
            LoadMeasureBlacklist();
            _queueProcessorTask = Task.Run(ProcessInsertQueueAsync);
        }

        public IEnumerable<DataPoint> LoadData(string measurement, DateTime startTime, DateTime endTime, CacheResolution cacheResolution, bool newestOnly, KalaQlContext context, bool dontInvalidateCache_ForUseWhileCacheRebuild)
        {
            measurement = PathSanitizer.SanitizePath(measurement);
            if (newestOnly)
            {
                return this.LoadNewestDatapoint(measurement);
            }
            else if (cacheResolution.Resolution != Resolution.Full)
            {
                return CachingLayer.LoadDataFromCache(measurement, startTime, endTime, cacheResolution, context);
            }
            else
            {
                return LoadFullResolution(measurement, startTime, endTime, context, dontInvalidateCache_ForUseWhileCacheRebuild);
            }
        }

        public List<int> LoadAvailableYears(string measurement)
        {
            var measurementSubPath = PathSanitizer.SanitizePath(measurement);
            var measurementPath = Path.Combine(DataDirectory, measurementSubPath);
            var years = Directory.GetDirectories(measurementPath);
            var yearsInt = years.Select(dd => int.Parse(Path.GetFileName(dd))).ToList();
            return yearsInt;
        }


        public IEnumerable<DataPoint> LoadNewestDatapoint(string measurement)
        {
            var measurementSubPath = PathSanitizer.SanitizePath(measurement);
            var measurementPath = Path.Combine(DataDirectory, measurementSubPath);
            if (!Directory.Exists(measurementPath))
            {
                yield break;
            }
            foreach (var yearPath in Directory.GetDirectories(measurementPath).OrderDescending())
            {
                foreach (var monthDir in Directory.GetDirectories(yearPath).OrderDescending())
                {
                    var month = int.Parse(Path.GetFileName(monthDir));

                    foreach (var file in Directory.GetFiles(monthDir, $"{measurementSubPath}*.dat").OrderByDescending(fn => fn.Substring(fn.Length - FilenameDatePatternLength)))
                    {
                        var lastLine = LastLineReader.ReadLastLine(file);
                        if (string.IsNullOrEmpty(lastLine))
                        {
                            yield break;
                        }
                        var fn = Path.GetFileNameWithoutExtension(file);
                        var datePart = fn.Substring(fn.Length - 10, 10);
                        ReadOnlySpan<char> dateSpan = datePart.AsSpan();
                        int fileyear = int.Parse(dateSpan.Slice(0, 4));
                        int filemonth = int.Parse(dateSpan.Slice(5, 2));
                        int fileday = int.Parse(dateSpan.Slice(8, 2));
                        var dp = DatFileParser.ParseLine(fileyear, filemonth, fileday, lastLine, file, -1);
                        yield return dp;
                        yield break;
                    }
                }
            }
        }

        /// <summary>
        /// Neuester Zeitstempel aus als sortiert markierten (#) Tagesdateien. Nur bei diesen ist die letzte Zeile
        /// garantiert das Maximum der Datei und damit als Wasserlinie fuer die verspaetete-Insert-Entscheidung brauchbar.
        /// Die letzte Zeile einer unsortierten (_) Datei ist beliebig und darf die Wasserlinie nie setzen.
        /// </summary>
        private DateTime? GetNewestTimestampOfSortedFiles(string measurement)
        {
            var measurementSubPath = PathSanitizer.SanitizePath(measurement);
            var measurementPath = Path.Combine(DataDirectory, measurementSubPath);
            if (!Directory.Exists(measurementPath))
            {
                return null;
            }
            foreach (var yearPath in Directory.GetDirectories(measurementPath).OrderDescending())
            {
                foreach (var monthDir in Directory.GetDirectories(yearPath).OrderDescending())
                {
                    foreach (var file in EnumerateDayFiles(monthDir, measurementSubPath)
                                .Where(StorageAccess.IsSortMarkSet)
                                .OrderByDescending(GetFileDateKey))
                    {
                        var lastLine = LastLineReader.ReadLastLine(file);
                        if (string.IsNullOrEmpty(lastLine))
                        {
                            continue;
                        }
                        if (!TryGetDayFileDate(file, out int fileyear, out int filemonth, out int fileday))
                        {
                            continue;
                        }
                        try
                        {
                            return DatFileParser.ParseLine(fileyear, filemonth, fileday, lastLine, file, -1).StartTime;
                        }
                        catch (Exception ex)
                        {
                            LogException(ex, $"Reading last line of sorted file {file}");
                        }
                    }
                }
            }
            return null;
        }

        /// <summary>
        /// Tagesdateien dieses Messwerts im Monatsordner mit exaktem Namensaufbau
        /// "&lt;measurement&gt;&lt;#|_&gt;yyyy-MM-dd.dat". Bewusst ohne Directory-Suchmuster: Messwerte koennen
        /// wildcard-artige Zeichen enthalten (z.B. "[%]"), und eine reine Praefixbetrachtung wuerde
        /// Nachbar-Messwerte mit gleichem Praefix einfangen.
        /// </summary>
        private static IEnumerable<string> EnumerateDayFiles(string monthDir, string measurementSubPath)
        {
            return Directory.EnumerateFiles(monthDir)
                .Where(fp =>
                {
                    var name = Path.GetFileName(fp);
                    return name.Length == measurementSubPath.Length + DayFileSuffixLength
                        && name.StartsWith(measurementSubPath, StringComparison.Ordinal)
                        && (name[measurementSubPath.Length] == '#' || name[measurementSubPath.Length] == '_');
                });
        }

        /// <summary>
        /// Der Datumsteil des Dateinamens ohne Sortier-Marker, damit '#' und '_' nie an der Sortierung teilhaben.
        /// </summary>
        private static string GetFileDateKey(string filepath)
        {
            return filepath.Substring(filepath.Length - (DayFileSuffixLength - 1), DayFileSuffixLength - 1);
        }

        private static bool TryGetDayFileDate(string filepath, out int year, out int month, out int day)
        {
            // Dateisteil: "yyyy-MM-dd.dat", Datum beginnt direkt nach dem Sortier-Marker
            var name = Path.GetFileName(filepath);
            var datePart = name.AsSpan(name.Length - (DayFileSuffixLength - 1), 10);
            year = month = day = 0;
            if (!int.TryParse(datePart.Slice(0, 4), out year)
                || !int.TryParse(datePart.Slice(5, 2), out month)
                || !int.TryParse(datePart.Slice(8, 2), out day))
            {
                return false;
            }
            try
            {
                _ = new DateOnly(year, month, day);
            }
            catch (ArgumentOutOfRangeException)
            {
                return false;
            }
            return true;
        }

        private IEnumerable<DataPoint> LoadFullResolution(string measurement, DateTime startTime, DateTime endTime, KalaQlContext context, bool dontInvalidateCache_ForUseWhileCacheRebuild)
        {
            (string measurementPathPart, string measurementPath) = GetMeasurementDirectory(measurement);

            using (var sa = StorageAccess.ForReadMultiFile(measurementPath, measurementPathPart, startTime, endTime, context))
            {
                foreach (var dp in sa.OpenStreamReaders().StreamMergeDataPoints_MaterializeSortIfNeeded(measurement, dontInvalidateCache_ForUseWhileCacheRebuild))
                {
                    yield return dp;
                }
            }
        }

        public IEnumerable<Dictionary<string, object>> CopyFilesFromMeasurementToMeasurement(string measurement, string targetmeasurement, KalaQlContext context)
        {
            BufferedWriterSvc.ForceFlushWriters();

            (string measurementPathPart_Source, string measurementPath_Source) = GetMeasurementDirectory(measurement);
            (string measurementPathPart_Target, string measurementPath_Target) = GetMeasurementDirectory(targetmeasurement);

            FileSystemHelper.DirectoryCopy(measurementPath_Source, measurementPath_Target, true);

            yield return new Dictionary<string, object>() { { "msg", $"copied {measurementPath_Source} into {measurementPath_Target}" } };
        }

        private (string measurementPathPart, string measurementPath) GetMeasurementDirectory(string measurement)
        {
            string measurementPathPart = PathSanitizer.SanitizePath(measurement);
            string measurementPath = Path.Combine(DataDirectory, measurementPathPart);
            return (measurementPathPart, measurementPath);
        }

        public IEnumerable<Dictionary<string, object>> MoveMeasurement(string measurementOld, string measurementNew, KalaQlContext context)
        {
            var measurementPathPartOld = PathSanitizer.SanitizePath(measurementOld);
            var measurementPathOld = Path.Combine(DataDirectory, measurementPathPartOld);

            var measurementPathPartNew = PathSanitizer.SanitizePath(measurementNew);
            var measurementPathNew = Path.Combine(DataDirectory, measurementPathPartNew);
            var measurementPathNewBak = Path.Combine(DataDirectory, measurementPathPartNew + $".bak_{DateTime.Now.ToString("s")}");

            if (Directory.Exists(measurementPathNew))
            {
                Directory.Move(measurementPathNew, measurementPathNewBak);
            }

            Directory.Move(measurementPathOld, measurementPathNew);
            yield return new Dictionary<string, object>() { { "msg", $"renamed {measurementPathOld} to {measurementPathNew} (backup in {measurementPathNewBak}" } };
        }


        public void Insert(string measurement, DataPoint dataPoint, string? source = "input")
        {
            Insert(dataPoint.AsLineData(measurement), source);
        }

        /// <summary>
        /// Expects Data in the Form
        /// "<measurement> <timestamp:YYYY-MM-DDTHH:mm:ss.zzzzzzz <value>"
        /// </summary>
        /// <param name="kalaLinedata"></param>
        /// <param name="locking"></param>
        public void Insert(string kalaLinedata, string? source = "input")
        {
            InsertQueued(kalaLinedata, source);
        }

        /// <summary>
        /// Fügt die angelieferten Daten in eine Queue je Zieldatei ein, die Queues werden asynchron abgearbeitet und dabei mittels einer Logik synonym Methode public void Insert(string kalaLinedata, string? source = "input") eingefügt
        /// </summary>
        /// <param name="kalaLinedata"></param>
        /// <param name="source"></param>
        public void InsertQueued(string kalaLinedata, string? source = "input")
        {
            if (ShuttingDown)
            {
                return;
            }
            _insertQueue.Enqueue(kalaLinedata);
            _workAvailable.Release();
        }

        // Serialisiert ProcessLines ueber alle Threads (Insert-Queue-Consumer UND Flush-Aufrufe des
        // Lesepfads). Ohne dieses Lock entscheiden zwei Threads aus demselben Wasserstand (#LatestEntries)
        // und appenden in umgekehrter Reihenfolge in eine #-Datei -> Unsorted-Inversion (PROD 2026-12-03).
        private readonly Lock _insertProcessLock = new();

        internal void ProcessLines(IEnumerable<string> linesToProcess)
        {
            if (!linesToProcess.Any()) return;

            // CritSec: IsDelayedInsert-Entscheidung + Append muessen atomar gegen andere
            // ProcessLines-Aufrufe sein (TOCTOU auf LatestEntries + Append-Reihenfolge).
            lock (_insertProcessLock)
            {
                var writesByFile = new Dictionary<string, List<string>>();
                int processedCount = 0;

                foreach (var kalaLinedata in linesToProcess.Order())
                {
                    try
                    {
                        ParseRawData(kalaLinedata, out string measurement, out ReadOnlySpan<char> datetime_yyyy_MM_ddTHH_mm_ss_fffffff, out string datetimeHHmmssfffffff, out string valueString);

                        if (IsBlacklisted(measurement, false))
                        {
                            continue;
                        }

                        string filePath = GetInsertTargetFilepath(measurement, datetime_yyyy_MM_ddTHH_mm_ss_fffffff);

                        if (IsDelayedInsert(measurement, datetime_yyyy_MM_ddTHH_mm_ss_fffffff))
                        {
                            DateOnly dt = new DateOnly(
                                int.Parse(datetime_yyyy_MM_ddTHH_mm_ss_fffffff.Slice(0, 4)),
                                int.Parse(datetime_yyyy_MM_ddTHH_mm_ss_fffffff.Slice(5, 2)),
                                int.Parse(datetime_yyyy_MM_ddTHH_mm_ss_fffffff.Slice(8, 2))
                            );
                            CachingLayer.Mark2Invalidate(measurement, dt);
                        }
                        else
                        {
                            filePath = StorageAccess.SetSortMark(filePath, true);
                        }

                        var sb = stringBuilderPool.Get();
                        sb.Clear();
                        sb.Append(datetimeHHmmssfffffff);
                        sb.Append(" ");
                        sb.Append(valueString);
                        var lineToWrite = sb.ToString();
                        stringBuilderPool.Return(sb);

                        if (!writesByFile.TryGetValue(filePath, out var lines))
                        {
                            lines = new List<string>();
                            writesByFile[filePath] = lines;
                        }
                        lines.Add(lineToWrite);
                        processedCount++;
                    }
                    catch (Exception ex)
                    {
                        LogException(ex, $"Processing line: '{kalaLinedata}'");
                    }
                }

                foreach (var kvp in writesByFile)
                {
                    var filePath = kvp.Key;
                    var fileLines = kvp.Value;
                    BufferedWriterSvc.DoWrite(filePath, (writer) =>
                    {
                        foreach (var line in fileLines)
                        {
                            writer.Append(line);
                            writer.AppendNewline();
                        }
                    });
                }

                // Track throughput
                var now = DateTime.UtcNow;
                for (int i = 0; i < processedCount; i++)
                {
                    _processedItemsTimestamps.Enqueue(now);
                }
            }
        }

        public bool TaskIsWaiting { get; set; } = true;
        private async Task ProcessInsertQueueAsync()
        {
            var token = _cancellationTokenSource.Token;
            var itemsToProcess = new List<string>();
            while (!token.IsCancellationRequested)
            {
                try
                {
                    TaskIsWaiting = true;
                    await _workAvailable.WaitAsync(token);
                    TaskIsWaiting = false;
                }
                catch (OperationCanceledException)
                {
                    break; // Exit loop on cancellation
                }

                while (_insertQueue.TryDequeue(out var item))
                {
                    itemsToProcess.Add(item);
                }

                ProcessLines(itemsToProcess);
                itemsToProcess.Clear();
            }
        }

        public void ProcessRemainingQueueItems()
        {
            var itemsToProcess = new List<string>();
            while (_insertQueue.TryDequeue(out var item))
            {
                itemsToProcess.Add(item);
            }
            ProcessLines(itemsToProcess);
        }

        private bool IsDelayedInsert(string measurement, ReadOnlySpan<char> datetime_yyyy_MM_ddTHH_mm_ss_fffffff)
        {
            var toCheckTime = datetime_yyyy_MM_ddTHH_mm_ss_fffffff.ToString();
            if (!this.LatestEntries.ContainsKey(measurement))
            {
                var newest = GetNewestTimestampOfSortedFiles(measurement);
                this.LatestEntries.TryAdd(measurement, (newest ?? DateTime.MinValue).ToString("yyyy-MM-ddTHH:mm:ss.fffffff"));
            }

            if (this.LatestEntries[measurement].CompareTo(toCheckTime) < 0)
            {
                this.LatestEntries[measurement] = toCheckTime;
                return false;
            }
            else
            {
                return true;
            }
        }

        private void LoadMeasureBlacklist()
        {
            var blackListDirs = Directory.GetDirectories(this.BlacklistDirectory, "*", new EnumerationOptions() { BufferSize = ReadBuffer, RecurseSubdirectories = false });
            ConcurrentDictionary<string, bool> newBl = new ConcurrentDictionary<string, bool>();
            foreach (var blDir in blackListDirs)
            {
                newBl.AddOrUpdate(Path.GetFileName(blDir), true, (string dir, bool old) => true);
            }
            this.MeasurementBlacklist = newBl;
        }

        public bool IsBlacklisted(string measurement, bool checkOnDisk = true)
        {
            if (MeasurementBlacklist.ContainsKey(measurement))
            {
                return true;
            }
            (string measurementPathPart, string measurementPath) = GetMeasurementDirectory(measurement);
            var blDir = Path.Combine(this.BlacklistDirectory, measurementPathPart);
            if (checkOnDisk && Directory.Exists(blDir))
            {
                MeasurementBlacklist.AddOrUpdate(measurement, true, (string dir, bool old) => true);
                return true;
            }
            return false;
        }

        public IEnumerable<Dictionary<string, object?>> Blacklist(string measurement)
        {
            yield return Msg.Get("msg", $"Live Blacklisting {measurement}");
            MeasurementBlacklist.AddOrUpdate(measurement, true, (string dir, bool old) => true);
            (string measurementPathPart, string measurementPath) = GetMeasurementDirectory(measurement);
            BufferedWriterSvc.ForceFlushWriters();
            yield return Msg.Get("msg", $"Live Blacklisted {measurement}");
            if (Directory.Exists(measurementPath))
            {
                yield return Msg.Get("msg", $"Moving directory to Blacklist-Directory {measurement}");
                Directory.Move(measurementPath, Path.Combine(this.BlacklistDirectory, measurementPathPart));
                yield return Msg.Get("msg", $"Moved directory to Blacklist-Directory {measurement}");
            }
        }

        public IEnumerable<Dictionary<string, object?>> UnBlacklist(string measurement)
        {

            (string measurementPathPart, string measurementPath) = GetMeasurementDirectory(measurement);
            BufferedWriterSvc.ForceFlushWriters();

            var blDir = Path.Combine(this.BlacklistDirectory, measurementPathPart);
            if (Directory.Exists(blDir))
            {
                yield return Msg.Get("msg", $"Moving blacklist directory to data-directory {measurement}");
                Directory.Move(blDir, measurementPath);
                yield return Msg.Get("msg", $"Moved blacklist directory to data-directory {measurement}");
            }

            yield return Msg.Get("msg", $"Live Unblacklisting {measurement}");
            MeasurementBlacklist.Remove(measurement, out bool randombit);
            yield return Msg.Get("msg", $"Live Unblacklisted {measurement}");
        }

        public IEnumerable<Dictionary<string, object>> GetStatistics()
        {
            var stats = new Dictionary<string, object>();

            // Queue stats
            stats["InsertQueueLength"] = _insertQueue.Count;

            // Throughput
            var now = DateTime.UtcNow;
            var limit15 = now.AddMinutes(-15);
            while (_processedItemsTimestamps.TryPeek(out var peek) && peek < limit15)
            {
                _processedItemsTimestamps.TryDequeue(out _);
            }

            var timestamps = _processedItemsTimestamps.ToArray();
            int c1 = 0, c5 = 0, c10 = 0, c1s = 0, c10s = 0;
            var c15 = timestamps.Length;
            var limit1s = now.AddSeconds(-1);
            var limit10s = now.AddSeconds(-10);
            var limit1 = now.AddMinutes(-1);
            var limit5 = now.AddMinutes(-5);
            var limit10 = now.AddMinutes(-10);

            foreach (var ts in timestamps)
            {
                if (ts > limit1s) c1s++;
                if (ts > limit10s) c10s++;
                if (ts > limit1) c1++;
                if (ts > limit5) c5++;
                if (ts > limit10) c10++;
            }
            stats["ThroughputLast1Sec"] = c1s;
            stats["ThroughputLast10Sec"] = c10s;
            stats["ThroughputLast1Min"] = c1;
            stats["ThroughputLast5Min"] = c5;
            stats["ThroughputLast10Min"] = c10;
            stats["ThroughputLast15Min"] = c15;

            // Exceptions
            stats["Last10Exceptions"] = _lastExceptions.ToArray();

            // Other stats
            stats["CreatedDirectoriesCount"] = CreatedDirectories.Count;
            stats["BlacklistedMeasurementsCount"] = MeasurementBlacklist.Count;
            stats["LatestEntriesCacheCount"] = LatestEntries.Count;
            stats["ProcessedItemsTimestampCache"] = _processedItemsTimestamps.Count;

            yield return stats;
        }

        public string GetInsertTargetFilepath(string measurement, ReadOnlySpan<char> datetime_yyyy_MM_dd)
        {
            // Create the directory path
            var directoryPath = Path.Combine(DataDirectory, measurement, datetime_yyyy_MM_dd.Slice(0, 4).ToString(), datetime_yyyy_MM_dd.Slice(5, 2).ToString());

            if (!CreatedDirectories.ContainsKey(directoryPath))
            {
                Directory.CreateDirectory(directoryPath);
                CreatedDirectories.AddOrUpdate(directoryPath, 0, (string key, byte old) => { return 0; });
            }

            // Create the file path
            var sb = stringBuilderPool.Get();
            sb.Clear();
            sb.Append(measurement);
            sb.Append('_'); //marks new as unsorted
            sb.Append(datetime_yyyy_MM_dd.Slice(0, 10)); //YYYY-MM-dd
            sb.Append(".dat");
            var filePath = Path.Combine(directoryPath, sb.ToString());
            stringBuilderPool.Return(sb);
            return filePath;
        }

        private static void ParseRawData(string rawData, out string measurement, out ReadOnlySpan<char> datetime, out string datetimeHHmmssfffffff, out string valueString)
        {
            // Parse the raw data
            ReadOnlySpan<char> span = rawData.AsSpan();

            int index = span.IndexOf(' ');
            measurement = span.Slice(0, index).ToString();
            measurement = PathSanitizer.SanitizePath(measurement);

            span = span.Slice(index + 1);
            index = 27; //Länge von yyyy-MM-ddTHH:mm:ss.fffffff hartkodiert statt Ende suchen
            datetime = span.Slice(0, index);
            datetimeHHmmssfffffff = datetime.Slice(11).ToString();
            span = span.Slice(index + 1);
            ReadOnlySpan<char> valueRaw = null;
            valueRaw = span.Slice(0);
            valueString = valueRaw.ToString().Replace('\n', '|');
        }

        public List<string> LoadMeasurementList()
        {
            var measurements = Directory.GetDirectories(DataDirectory);
            return measurements.Select(d => Path.GetFileName(d)).OrderBy(e => e).ToList();
        }

        public List<string> LoadBlacklistedMeasurements()
        {
            var measurements = Directory.GetDirectories(BlacklistDirectory);
            return measurements.Select(d => Path.GetFileName(d)).OrderBy(e => e).ToList();
        }

        public void Dispose()
        {
            Dispose(true);
            GC.SuppressFinalize(this);
        }

        protected virtual void Dispose(bool disposing)
        {
            if (_disposed)
            {
                return;
            }

            if (disposing)
            {
                Shutdown();
            }
            _disposed = true;
        }

        public void Flush(string filePath)
        {
            ProcessRemainingQueueItems();
            this.BufferedWriterSvc.ForceFlushWriter(filePath);
        }

        private void InsertError(string err)
        {
            var line = $"kala/errors {DateTime.Now.ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ss.fffffff")} {err.Replace("\n", " | ")}";
            this.Insert(line);
        }
        public void InsertLog(string msg)
        {
            var line = $"kala/logs {DateTime.Now.ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ss.fffffff")} {msg.Replace("\n", " | ")}";
            this.Insert(line);
        }

        public void LogException(Exception ex, string? context = null)
        {
            var errorForMemory = $"[{DateTime.UtcNow:O}] {(context != null ? $"Context: {context}\n" : "")}{ex.ToString()}";
            _lastExceptions.Enqueue(errorForMemory);
            while (_lastExceptions.Count > 10)
            {
                _lastExceptions.TryDequeue(out _);
            }

            var errorForFile = (context != null ? $"Context: {context} | " : "") + ex.ToString();
            InsertError(errorForFile);
        }

        public IEnumerable<Dictionary<string, object?>> SortRawFiles(string measurement, KalaQlContext context)
        {
            var q = new KalaQuery()
                .Add(new Op_Load("SortRawFiles", "toSort", measurement, DateTime.MinValue, DateTime.MaxValue, CacheResolutionPredefined.NoCache, false))
                .Add(new Op_Publish("SortRawFiles", new List<string>() { "toSort" }, PublishMode.MultipleResultsets));
            var localresult = q.Execute(context.DataLayer).ResultSets!.First().Resultset;

            DateTime day = DateTime.MinValue;
            foreach (var r in localresult) // iterate to load everything
            {
                if (day < r.StartTime)
                {
                    yield return new Dictionary<string, object?>() { { "msg", $"Sort of day {r.StartTime.Date} done" } };
                    day = r.StartTime.AddDays(1);
                }
                Pools.DataPoint.Return(r);
            }
            Console.WriteLine($"Sorted measurement {measurement}.");
            yield return new Dictionary<string, object?>() { { "msg", $"Sorted measurement {measurement}." } };
        }

        public void Shutdown()
        {
            if (ShuttingDown) return;
            ShuttingDown = true;
            _cancellationTokenSource.Cancel();
            _workAvailable.Release();
            try
            {
                _queueProcessorTask.Wait();
            }
            catch (AggregateException ex) when (ex.InnerExceptions.All(e => e is OperationCanceledException))
            {
                // Expected exception on cancellation.
            }
            finally
            {
                _cancellationTokenSource.Dispose();
                _workAvailable.Dispose();
            }
            ProcessRemainingQueueItems();
            this.BufferedWriterSvc.Dispose();
        }

        public bool DoesMeasurementExist(string measurement)
        {
            (string measurementPathPart, string measurementPath) = GetMeasurementDirectory(measurement);
            return Directory.Exists(measurementPath);
        }

        public void WriteMatViewFile(string viewName, List<string> lines)
        {
            (string measurementPathPart, string measurementPath) = GetMeasurementDirectory(viewName);
            Directory.CreateDirectory(measurementPath); // Sicherstellen, dass das Verzeichnis existiert
            var viewDefFile = Path.Combine(measurementPath, "viewdef.txt");
            File.WriteAllLines(viewDefFile, lines);
        }

        public List<MatView> LoadMatViews()
        {
            EnumerationOptions optionFindFilesRecursive = new EnumerationOptions()
            {
                BufferSize = 131072,
                RecurseSubdirectories = true,
                ReturnSpecialDirectories = false,
                AttributesToSkip = FileAttributes.Hidden | FileAttributes.System // System hinzugefügt
            };
            string filter = "viewdef.txt";
            // Nur Dateien suchen, nicht Verzeichnisse, die zufällig so heißen
            var matViewFiles = Directory.GetFiles(DataDirectory, filter, optionFindFilesRecursive);
            var ret = matViewFiles.Select(f => new MatView(f)).ToList();
            return ret;
        }

        public void DeleteMeasurementAndMatViewDefinition(string measurementName)
        {
            measurementName = PathSanitizer.SanitizePath(measurementName);
            (string measurementPathPart, string measurementPath) = GetMeasurementDirectory(measurementName);

            if (Directory.Exists(measurementPath))
            {
                try
                {
                    Directory.Delete(measurementPath, true); // Rekursives Löschen
                    // Optional: Logging
                    // this.CachingLayer.InvalidateMeasurementCache(measurementName); // Falls Caching betroffen ist
                }
                catch (IOException ex)
                {
                    // Fehlerbehandlung, z.B. Loggen oder spezifischere Exception werfen
                    throw new InvalidOperationException($"Could not delete measurement directory '{measurementPath}'. It might be in use or access denied.", ex);
                }
                catch (UnauthorizedAccessException ex)
                {
                    throw new InvalidOperationException($"Access denied while trying to delete measurement directory '{measurementPath}'.", ex);
                }
            }
            // Optional: Loggen, falls das Verzeichnis nicht existiert
        }

        public IEnumerable<Dictionary<string, object>> GetMeasureSpace(string[]? measurements)
        {
            IEnumerable<string> targetMeasurements;
            
            if (measurements != null)
            {
                targetMeasurements = measurements;
            }
            else
            {
                // Load measurements from both data and blacklist directories
                var dataMeasurements = LoadMeasurementList();
                var blacklistMeasurements = LoadBlacklistedMeasurements();
                targetMeasurements = dataMeasurements.Concat(blacklistMeasurements).Distinct();
            }
            
            foreach (var measurement in targetMeasurements)
            {
                var measurementPath = Path.Combine(DataDirectory, PathSanitizer.SanitizePath(measurement));
                var isBlacklisted = IsBlacklisted(measurement, true);
                
                // If blacklisted, check the blacklist directory
                if (isBlacklisted)
                {
                    measurementPath = Path.Combine(BlacklistDirectory, PathSanitizer.SanitizePath(measurement));
                }
                
                if (!Directory.Exists(measurementPath))
                {
                    yield return new Dictionary<string, object>
                    {
                        { "Measurement", measurement },
                        { "SizeBytes", 0L },
                        { "SizeMB", 0.0 },
                        { "FileCount", 0 },
                        { "From", null },
                        { "To", null },
                        { "Blacklisted", isBlacklisted }
                    };
                    continue;
                }

                var files = Directory.GetFiles(measurementPath, "*.dat", SearchOption.AllDirectories);
                long totalBytes = 0;
                DateTime? minDate = null;
                DateTime? maxDate = null;
                
                foreach (var file in files)
                {
                    var fi = new FileInfo(file);
                    totalBytes += fi.Length;
                    
                    // Extract date from filename (YYYY-MM-DD pattern)
                    var fn = Path.GetFileNameWithoutExtension(file);
                    var datePart = fn.Substring(fn.Length - 10, 10);
                    if (DateTime.TryParseExact(datePart, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var fileDate))
                    {
                        if (!minDate.HasValue || fileDate < minDate) minDate = fileDate;
                        if (!maxDate.HasValue || fileDate > maxDate) maxDate = fileDate;
                    }

                }
                
                yield return new Dictionary<string, object>
                {
                    { "Measurement", measurement },
                    { "SizeBytes", totalBytes },
                    { "SizeMB", Math.Round(totalBytes / (1024.0 * 1024.0), 2) },
                    { "FileCount", files.Length },
                    { "From", minDate?.ToString("yyyy-MM-dd HH:mm:ss") },
                    { "To", maxDate?.ToString("yyyy-MM-dd HH:mm:ss") },
                    { "Blacklisted", isBlacklisted }
                };
            }
        }

        public IEnumerable<Dictionary<string, object>> GetMeasureDetails(string[]? measurements)
        {
            IEnumerable<string> targetMeasurements = measurements != null ? measurements : LoadMeasurementList();
            
            foreach (var measurement in targetMeasurements)
            {
                var measurementPath = Path.Combine(DataDirectory, PathSanitizer.SanitizePath(measurement));
                if (!Directory.Exists(measurementPath))
                {
                    yield return new Dictionary<string, object>
                    {
                        { "Measurement", measurement },
                        { "Exists", false },
                        { "Error", "Directory not found" }
                    };
                    continue;
                }

                var files = Directory.GetFiles(measurementPath, "*.dat", SearchOption.AllDirectories);
                long totalBytes = 0;
                DateTime? oldestFile = null;
                DateTime? newestFile = null;
                
                foreach (var file in files)
                {
                    var fi = new FileInfo(file);
                    totalBytes += fi.Length;
                    if (!oldestFile.HasValue || fi.CreationTime < oldestFile)
                        oldestFile = fi.CreationTime;
                    if (!newestFile.HasValue || fi.CreationTime > newestFile)
                        newestFile = fi.CreationTime;
                }

                yield return new Dictionary<string, object>
                {
                    { "Measurement", measurement },
                    { "Exists", true },
                    { "SizeBytes", totalBytes },
                    { "SizeMB", Math.Round(totalBytes / (1024.0 * 1024.0), 2) },
                    { "FileCount", files.Length },
                    { "OldestFileDate", oldestFile?.ToString("yyyy-MM-dd HH:mm:ss") ?? "N/A" },
                    { "NewestFileDate", newestFile?.ToString("yyyy-MM-dd HH:mm:ss") ?? "N/A" },
                    { "IsBlacklisted", IsBlacklisted(measurement, true) }
                };
            }
        }

        public IEnumerable<Dictionary<string, object>> DeleteMeasure(string measurement, KalaQlContext context)
        {
            measurement = PathSanitizer.SanitizePath(measurement);
            var measurementPath = Path.Combine(DataDirectory, measurement);
            
            yield return new Dictionary<string, object> { { "msg", $"Starting deletion of measurement '{measurement}'" } };
            
            if (!Directory.Exists(measurementPath))
            {
                yield return new Dictionary<string, object> { { "error", $"Measurement '{measurement}' does not exist" } };
                yield break;
            }

            var results = new List<Dictionary<string, object>>();
            try
            {
                // Delete from data directory
                Directory.Delete(measurementPath, true);
                results.Add(new Dictionary<string, object> { { "msg", $"Deleted data directory '{measurementPath}'" } });

                // Also delete from blacklist if it exists there
                var blacklistPath = Path.Combine(BlacklistDirectory, measurement);
                if (Directory.Exists(blacklistPath))
                {
                    Directory.Delete(blacklistPath, true);
                    results.Add(new Dictionary<string, object> { { "msg", $"Deleted blacklist directory '{blacklistPath}'" } });
                }

                // Remove from blacklist cache
                MeasurementBlacklist.TryRemove(measurement, out _);

                results.Add(new Dictionary<string, object> { { "msg", $"Successfully deleted measurement '{measurement}'" } });
            }
            catch (Exception ex)
            {
                results.Add(new Dictionary<string, object> { { "error", $"Failed to delete measurement: {ex.Message}" } });
                LogException(ex, $"Deleting measurement {measurement}");
            }

            foreach (var result in results)
            {
                yield return result;
            }
        }

        public IEnumerable<Dictionary<string, object>> TruncateMeasure(string measurement, KalaQlContext context)
        {
            measurement = PathSanitizer.SanitizePath(measurement);
            var measurementPath = Path.Combine(DataDirectory, measurement);
            
            yield return new Dictionary<string, object> { { "msg", $"Starting truncation of measurement '{measurement}'" } };
            
            if (!Directory.Exists(measurementPath))
            {
                yield return new Dictionary<string, object> { { "error", $"Measurement '{measurement}' does not exist" } };
                yield break;
            }

            var results = new List<Dictionary<string, object>>();
            try
            {
                // Flush any pending writes
                BufferedWriterSvc.ForceFlushWriters();

                // Delete all .dat files in the measurement directory
                var files = Directory.GetFiles(measurementPath, "*.dat", SearchOption.AllDirectories);
                int deletedCount = 0;
                
                foreach (var file in files)
                {
                    try
                    {
                        File.Delete(file);
                        deletedCount++;
                    }
                    catch (Exception ex)
                    {
                        results.Add(new Dictionary<string, object> { { "warning", $"Failed to delete file '{file}': {ex.Message}" } });
                        LogException(ex, $"Truncating file {file}");
                    }
                }

                // Remove from blacklist cache if present
                MeasurementBlacklist.TryRemove(measurement, out _);

                results.Add(new Dictionary<string, object> { { "msg", $"Truncated {deletedCount} files from measurement '{measurement}'" } });
            }
            catch (Exception ex)
            {
                results.Add(new Dictionary<string, object> { { "error", $"Failed to truncate measurement: {ex.Message}" } });
                LogException(ex, $"Truncating measurement {measurement}");
            }

            foreach (var result in results)
            {
                yield return result;
            }
        }

        public class MatView
        {
            public string Query { get; set; } = string.Empty; // Standardwert
            public string ViewdefFilePath { get; }
            public DateTime NewestContent = DateTime.MinValue;

            public MatView(string viewdefFilePath)
            {
                ViewdefFilePath = viewdefFilePath;
                this.Read();
            }

            private void Read()
            {
                if (!File.Exists(ViewdefFilePath))
                {
                    // Datei existiert nicht, Query bleibt leer, NewestContent bleibt MinValue
                    return;
                }

                var lines = File.ReadAllLines(ViewdefFilePath);
                if (lines.Length > 0)
                {
                    DateTime.TryParseExact(lines[0], "yyyy-MM-ddTHH:mm:ss.fffffff", CultureInfo.InvariantCulture, DateTimeStyles.AllowWhiteSpaces, out var result);
                    this.NewestContent = result; // result ist MinValue bei Parse-Fehler, was ok ist
                }

                if (lines.Length >= 2) // Zeitstempel, dann Query
                {
                    // Query beginnt ab der zweiten Zeile (Index 1)
                    this.Query = string.Join(Environment.NewLine, lines.Skip(1));
                }
                // Wenn lines.Length == 1 (nur Timestamp), ist Query string.Empty
                // Wenn lines.Length == 0 (leere Datei), ist Query string.Empty
            }
        }
    }
}
