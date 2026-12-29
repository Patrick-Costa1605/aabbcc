using System.Diagnostics;
using System.Runtime.InteropServices;

namespace Lab.Messaging.Web;

/// <summary>Pára um processo sem o matar: a ligação fica aberta mas ninguém responde, como um PC bloqueado.</summary>
public static partial class ProcessFreezer
{
    [LibraryImport("ntdll.dll")]
    private static partial int NtSuspendProcess(IntPtr handle);

    public static void Freeze(Process process)
    {
        if (OperatingSystem.IsWindows())
        {
            var status = NtSuspendProcess(process.Handle);
            if (status != 0) throw new InvalidOperationException($"Não foi possível congelar o processo (0x{status:X}).");
            return;
        }

        using var kill = Process.Start("kill", ["-STOP", process.Id.ToString()]);
        kill.WaitForExit();
    }
}
