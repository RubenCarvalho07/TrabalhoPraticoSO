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

### Cenários de teste

Mantendo constantes o número total de tarefas (ex.: `10000`) e a capacidade da fila (ex.: `16`):

```bash
./tp_so 1 1 10000 16          # 1 produtor e 1 consumidor
./tp_so 2 1 10000 16          # 2 produtores e 1 consumidor
./tp_so 1 2 10000 16          # 1 produtor e 2 consumidores
./tp_so 2 2 10000 16          # 2 produtores e 2 consumidores
./tp_so 2 2 10000 16 --race   # Demonstração de race condition na atualização de variável partilhada
```
