# MultiforaDB installer for Windows -- which does not exist yet, and says so.
#
# This file is here because a Windows user looks for install.ps1, and a 404 does
# not explain anything. The reason is not lack of packaging work: the server
# cannot be built for Windows at all today.

Write-Host ""
Write-Host "MultiforaDB has no Windows build." -ForegroundColor Yellow
Write-Host ""
Write-Host "  The storage layer memory-maps its data file. src/pager.zig selects the"
Write-Host "  .mmap backing for every non-wasm target, and those paths call"
Write-Host "  std.posix.mmap / munmap / msync, which Windows does not provide, so"
Write-Host "  -Dtarget=x86_64-windows does not compile."
Write-Host ""
Write-Host "  The only other backing holds the whole database in a single heap"
Write-Host "  allocation. It exists for the browser demo and is documented in that"
Write-Host "  same file as 'not a deployment' with no durability guarantee, so"
Write-Host "  shipping it as a Windows build would advertise a database that is"
Write-Host "  capped by RAM and survives nothing."
Write-Host ""
Write-Host "  A Win32 CreateFileMapping/MapViewOfFile backing is real work with"
Write-Host "  crash-recovery consequences. It is recorded as deferred in PLAN.md."
Write-Host ""
Write-Host "What works today: WSL2." -ForegroundColor Green
Write-Host ""
Write-Host "    wsl --install"
Write-Host "    wsl"
Write-Host "    curl -fsSL https://raw.githubusercontent.com/shkmv/MultiforaDB/main/install.sh | sh"
Write-Host ""

exit 1
