# Sets the x64 MSVC environment a Developer PowerShell has (PATH with nmake and cl, INCLUDE, LIB), which ISA-L's
# build needs. It sets it in this PowerShell, so a plain one can run cargo, and, in a GitHub job, for the steps after
# this one. With `print`, it writes each variable as NAME=value, which is how the justfile takes them.
$ErrorActionPreference = 'Stop'
$names = 'PATH', 'INCLUDE', 'EXTERNAL_INCLUDE', 'LIB', 'LIBPATH', 'VCINSTALLDIR', 'VSCMD_ARG_TGT_ARCH'
# A shell this already ran in targets x64, and entering again would only lengthen PATH. A Developer PowerShell targets
# x86 unless told otherwise, and ISA-L does not link there, so it is entered again for x64.
if ($env:VSCMD_ARG_TGT_ARCH -ne 'x64') {
    $vswhere = "${env:ProgramFiles(x86)}\Microsoft Visual Studio\Installer\vswhere.exe"
    $vs = & $vswhere -latest -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationPath
    Import-Module (Join-Path $vs 'Common7\Tools\Microsoft.VisualStudio.DevShell.dll')
    Enter-VsDevShell -VsInstallPath $vs -SkipAutomaticLocation -DevCmdArguments '-arch=x64 -host_arch=x64' | Out-Null
}
foreach ($name in $names) {
    $line = "$name=$([Environment]::GetEnvironmentVariable($name))"
    if ($args -contains 'print') { $line }
    elseif ($env:GITHUB_ENV) { $line | Out-File -Append -Encoding utf8 $env:GITHUB_ENV }
}
