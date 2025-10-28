using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

class MonitorExportacion
{
    private static readonly string DirectorioMonitoreado = @"E:\tc_temp"; // \192.168.0.5\TC_TEMP montado local
    private static readonly string[] Prefijos = new[]
{
    "Orden de Ingeniería ERP",
    "Orden de Mantenimiento ERP",
    "ExportacionOI-ERP"
};
    private static readonly string RutaScriptIntermedio = @"E:\splm\Conector\ScriptIntermedio\ScriptIntermedio.exe";
    private static readonly string CarpetaLogs = @"E:\splm\Conector\MonitorExportacion\logs";
    private static readonly string CarpetaDestino = @"E:\splm\Conector\XML_TODO";

    // ---- Cola FIFO + control de duplicados ----
    private static readonly ConcurrentQueue<string> _fifo = new();
    private static readonly object _lockSet = new();
    private static readonly HashSet<string> _enqueued = new(StringComparer.OrdinalIgnoreCase);

    private static volatile bool _workerRunning = false;

    static void Main()
    {
        Directory.CreateDirectory(CarpetaLogs);
        Log($"[Inicio] Monitor activo en {DirectorioMonitoreado}");

        using var watcher = new FileSystemWatcher(DirectorioMonitoreado)
        {
            IncludeSubdirectories = false,
            NotifyFilter = NotifyFilters.FileName | NotifyFilters.DirectoryName | NotifyFilters.Size,
            Filter = "*"
        };

        watcher.Created += OnChanged;
        watcher.Renamed += OnChanged;
        watcher.EnableRaisingEvents = true;

        ScanPendientes();
        Log("Esperando eventos...");
        Thread.Sleep(Timeout.Infinite);
    }

    private static void OnChanged(object sender, FileSystemEventArgs e)
    {
        try
        {
            var full = e.FullPath ?? string.Empty;
            var name = e.Name ?? string.Empty;

            if (!EsArchivoObjetivo(full)) return;

            lock (_lockSet)
            {
                if (_enqueued.Contains(full))
                {
                    Log($"[Detectado DUP] {e.ChangeType}: {name} (ya en cola)");
                    return;
                }
                _enqueued.Add(full);
            }

            _fifo.Enqueue(full);
            Log($"[Encolado] {e.ChangeType}: {name}");
            StartWorkerIfNeeded();
        }
        catch (Exception ex)
        {
            Log($"[ERROR] {ex.Message}");
        }
    }


    private static bool EsArchivoObjetivo(string fullPath)
    {
        var name = Path.GetFileName(fullPath) ?? string.Empty;

        // Extensión válida: .xml o .plmxml
        bool extOk = fullPath.EndsWith(".xml", StringComparison.OrdinalIgnoreCase)
                  || fullPath.EndsWith(".plmxml", StringComparison.OrdinalIgnoreCase);
        if (!extOk) return false;

        // Prefijo válido (case-insensitive)
        foreach (var p in Prefijos)
            if (name.StartsWith(p, StringComparison.OrdinalIgnoreCase))
                return true;

        return false;
    }



    private static void StartWorkerIfNeeded()
    {
        if (_workerRunning) return;
        _workerRunning = true;

        Task.Run(async () =>
        {
            try
            {
                while (true)
                {
                    if (!_fifo.TryDequeue(out var plmxml))
                        break; // cola vacía

                    try
                    {
                        Log($"[TOMA] {Path.GetFileName(plmxml)}");
                        // Asegurar que el archivo está listo (no escribiéndose)
                        await EsperarArchivoListo(plmxml, timeoutMs: 120000); // 120s máx

                        // Ejecutar ScriptIntermedio para esta orden
                        EjecutarScript(plmxml);
                    }
                    catch (Exception exItem)
                    {
                        Log($"[ERROR item] {Path.GetFileName(plmxml)} -> {exItem.Message}");
                    }
                    finally
                    {
                        // permitir que un nuevo evento del mismo archivo se encole si reaparece
                        lock (_lockSet) _enqueued.Remove(plmxml);
                    }
                }
            }
            finally
            {
                _workerRunning = false;

                // Carrera: si alguien encoló mientras salíamos, relanzar worker
                if (!_fifo.IsEmpty) StartWorkerIfNeeded();
            }
        });
    }

    private static void EjecutarScript(string rutaPlmxml)
    {
        try
        {
            Log($"[Ejecución] ScriptIntermedio.exe \"{rutaPlmxml}\" \"{CarpetaDestino}\"");

            var psi = new ProcessStartInfo
            {
                FileName = RutaScriptIntermedio,
                Arguments = $"\"{rutaPlmxml}\" \"{CarpetaDestino}\"",
                CreateNoWindow = true,
                UseShellExecute = false,
                RedirectStandardOutput = true,
                RedirectStandardError = true
            };

            using var proc = new Process { StartInfo = psi };
            proc.OutputDataReceived += (_, e) => { if (e.Data != null) Log("[OUT] " + e.Data); };
            proc.ErrorDataReceived += (_, e) => { if (e.Data != null) Log("[ERR] " + e.Data); };

            proc.Start();
            proc.BeginOutputReadLine();
            proc.BeginErrorReadLine();
            proc.WaitForExit();

            Log("[FIN] ScriptIntermedio terminó con código " + proc.ExitCode);
        }
        catch (Exception ex)
        {
            Log($"[ERROR en ejecución] {ex.Message}");
        }
    }

    /// <summary>
    /// Espera a que el archivo se estabilice (tamaño constante y sin lock exclusivo).
    /// Reintenta hasta timeoutMs.
    /// </summary>
    private static async Task EsperarArchivoListo(string path, int timeoutMs)
    {
        var start = Environment.TickCount;
        long lastLen = -1;
        int estables = 0;

        while (true)
        {
            if (!File.Exists(path))
            {
                // archivo aún no visible
                await Task.Delay(500);
            }
            else
            {
                long len = 0;
                bool bloqueado = false;

                try
                {
                    len = new FileInfo(path).Length;
                    using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.None);
                    // si abre con FileShare.None, no está bloqueado
                }
                catch
                {
                    bloqueado = true;
                }

                if (!bloqueado && len == lastLen)
                {
                    estables++;
                    if (estables >= 3) // 3 checks seguidos OK (~1.5s)
                        return;
                }
                else
                {
                    estables = 0;
                    lastLen = len;
                }

                await Task.Delay(500);
            }

            if (Environment.TickCount - start > timeoutMs)
            {
                Log($"[WARN] Timeout esperando estabilidad del archivo: {Path.GetFileName(path)}. Se intenta igual.");
                return;
            }
        }
    }

    private static void Log(string mensaje)
    {
        var linea = $"{DateTime.Now:yyyy-MM-dd HH:mm:ss} - {mensaje}";
        Console.WriteLine(linea);
        try
        {
            Directory.CreateDirectory(CarpetaLogs);
            File.AppendAllText(Path.Combine(CarpetaLogs, "monitor.log"), linea + Environment.NewLine);
        }
        catch { /* evitar que un problema de log corte el flujo */ }
    }


    private static void EncolarSiCorresponde(string fullPath)
    {
        if (!EsArchivoObjetivo(fullPath)) return;

        var name = Path.GetFileName(fullPath) ?? string.Empty;

        lock (_lockSet)
        {
            if (_enqueued.Contains(fullPath))
            {
                Log($"[Detectado DUP] (scan) {name} (ya en cola)");
                return;
            }
            _enqueued.Add(fullPath);
        }

        _fifo.Enqueue(fullPath);
        Log($"[Encolado] (scan) {name}");
    }


    // 2) Escaneo inicial de pendientes:
    private static void ScanPendientes()
    {
        try
        {
            // Busca .xml y .plmxml en la carpeta
            foreach (var f in Directory.EnumerateFiles(DirectorioMonitoreado, "*.xml", SearchOption.TopDirectoryOnly))
                EncolarSiCorresponde(f);

            foreach (var f in Directory.EnumerateFiles(DirectorioMonitoreado, "*.plmxml", SearchOption.TopDirectoryOnly))
                EncolarSiCorresponde(f);

            if (!_fifo.IsEmpty) StartWorkerIfNeeded();
        }
        catch (Exception ex)
        {
            Log($"[ERROR scan inicial] {ex.Message}");
        }
    }



}
