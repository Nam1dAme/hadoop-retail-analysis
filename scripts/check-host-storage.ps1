# 检查 Windows 宿主机上各 WSL2 发行版虚拟磁盘所在卷的可用空间是否满足 120GB 门槛，并输出 JSON 报告。
& {
    $ErrorActionPreference = 'Stop'
    [Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)

    $results = @()
    $entries = @(Get-ChildItem -LiteralPath 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Lxss')

    foreach ($key in $entries) {
        $entry = Get-ItemProperty -LiteralPath $key.PSPath
        $base = [string]$entry.BasePath

        # 去除 Windows NT 扩展路径前缀（\\?\ 或 \??\）
        if ($base.StartsWith('\\?\') -or $base.StartsWith('\??\')) {
            $base = $base.Substring(4)
        }

        $row = [ordered]@{
            distribution = [string]$entry.DistributionName
            wsl_version = [int]$entry.Version
            base_path = $base
            observed_at = [DateTime]::UtcNow.ToString('o')
            required_free_bytes = 120GB
            gate_passed = $false
        }

        try {
            # 解析 VHDX 文件名并检查宿主机对应磁盘卷的剩余空间
            $vhdName = 'ext4.vhdx'
            if ($entry.PSObject.Properties.Name -contains 'VhdFileName' -and $entry.VhdFileName) {
                $vhdName = [string]$entry.VhdFileName
            }
            $vhdPath = Join-Path -Path $base -ChildPath $vhdName
            $drive = [System.IO.DriveInfo]::new([System.IO.Path]::GetPathRoot($vhdPath))

            $row.vhdx_path = $vhdPath
            $row.vhdx_exists = Test-Path -LiteralPath $vhdPath -PathType Leaf
            $row.host_volume = $drive.Name
            $row.available_free_bytes = $drive.AvailableFreeSpace
            $row.gate_passed = (
                $row.wsl_version -eq 2 `
                -and $row.vhdx_exists `
                -and $row.available_free_bytes -ge $row.required_free_bytes
            )
        } catch {
            $row.error = $_.Exception.GetType().Name
        }

        $results += $row
    }

    ConvertTo-Json -InputObject @($results) -Depth 5
}
