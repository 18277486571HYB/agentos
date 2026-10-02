param(
    [ValidateSet("format", "lint", "type", "contract", "test", "coverage", "pre-commit", "all")]
    [string]$Task = "all"
)

$ErrorActionPreference = "Stop"
Push-Location -LiteralPath (Split-Path -Parent $PSScriptRoot)

function Invoke-Check {
    param([string[]]$Arguments)
    & uv @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "uv $($Arguments -join ' ') failed with exit code $LASTEXITCODE"
    }
}

try {
    switch ($Task) {
        "format" { Invoke-Check @("run", "--locked", "ruff", "format", "--check", ".") }
        "lint" { Invoke-Check @("run", "--locked", "ruff", "check", ".") }
        "type" { Invoke-Check @("run", "--locked", "mypy", "src") }
        "contract" { Invoke-Check @("run", "--locked", "pytest", "tests/contract") }
        "test" { Invoke-Check @("run", "--locked", "pytest") }
        "coverage" { Invoke-Check @("run", "--locked", "pytest", "--cov=agentos", "--cov-branch", "--cov-report=term-missing") }
        "pre-commit" { Invoke-Check @("run", "--locked", "pre-commit", "run", "--all-files") }
        "all" {
            Invoke-Check @("run", "--locked", "pre-commit", "validate-config")
            Invoke-Check @("run", "--locked", "ruff", "format", "--check", ".")
            Invoke-Check @("run", "--locked", "ruff", "check", ".")
            Invoke-Check @("run", "--locked", "mypy", "src")
            Invoke-Check @("run", "--locked", "pytest", "tests/unit")
            Invoke-Check @("run", "--locked", "pytest", "tests/contract")
            Invoke-Check @("run", "--locked", "pytest", "--cov=agentos", "--cov-branch", "--cov-report=term-missing")
        }
    }
} finally {
    Pop-Location
}
