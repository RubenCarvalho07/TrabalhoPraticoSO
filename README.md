# TrabalhoPraticoSO

## Compilação

### Linux / macOS / Windows (MSYS2 ou MinGW-w64 com `pthread`)

```bash
gcc -Wall -Wextra -O2 tp_so.c -o tp_so -pthread
```

*(No Windows, o executável gerado será `tp_so.exe`.)*

## Execução

```bash
./tp_so <produtores> <consumidores> <total_tarefas> <capacidade_fila> [--race]
```
