#include <errno.h>
#include <pthread.h>
#include <semaphore.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

typedef struct {
    int id;
    int value;
    bool is_poison;
} Task;

typedef struct {
    Task *buffer;
    int capacity;
    int head;
    int tail;
    int count;
    pthread_mutex_t mutex;
    sem_t empty;
    sem_t full;
} TaskQueue;

typedef struct {
    int num_producers;
    int num_consumers;
    int total_tasks;
    int queue_capacity;
    bool demo_race;
} Config;

typedef struct {
    int produced_count;
    int processed_count;
    int *per_consumer;
    int num_consumers;
    int unsafe_counter; /* Usado apenas em --race para demonstrar race condition */
    pthread_mutex_t mutex;
} SystemStats;

typedef struct {
    int id;
    int start_task_id;
    int tasks_to_produce;
    TaskQueue *queue;
    SystemStats *stats;
    bool demo_race;
} ProducerArgs;

typedef struct {
    int id;
    TaskQueue *queue;
    SystemStats *stats;
    bool demo_race;
} ConsumerArgs;

static double elapsed_seconds(struct timespec start, struct timespec end) {
    return (double)(end.tv_sec - start.tv_sec) +
           (double)(end.tv_nsec - start.tv_nsec) / 1e9;
}

static bool queue_init(TaskQueue *q, int capacity) {
    if (capacity <= 0) {
        return false;
    }
    q->buffer = malloc((size_t)capacity * sizeof(Task));
    if (!q->buffer) {
        return false;
    }
    q->capacity = capacity;
    q->head = 0;
    q->tail = 0;
    q->count = 0;

    if (pthread_mutex_init(&q->mutex, NULL) != 0) {
        free(q->buffer);
        return false;
    }
    if (sem_init(&q->empty, 0, (unsigned int)capacity) != 0) {
        pthread_mutex_destroy(&q->mutex);
        free(q->buffer);
        return false;
    }
    if (sem_init(&q->full, 0, 0) != 0) {
        sem_destroy(&q->empty);
        pthread_mutex_destroy(&q->mutex);
        free(q->buffer);
        return false;
    }
    return true;
}

static void queue_destroy(TaskQueue *q) {
    sem_destroy(&q->full);
    sem_destroy(&q->empty);
    pthread_mutex_destroy(&q->mutex);
    free(q->buffer);
    q->buffer = NULL;
}

static void queue_push(TaskQueue *q, Task task) {
    sem_wait(&q->empty);
    pthread_mutex_lock(&q->mutex);

    q->buffer[q->tail] = task;
    q->tail = (q->tail + 1) % q->capacity;
    q->count++;

    pthread_mutex_unlock(&q->mutex);
    sem_post(&q->full);
}

static Task queue_pop(TaskQueue *q) {
    sem_wait(&q->full);
    pthread_mutex_lock(&q->mutex);

    Task task = q->buffer[q->head];
    q->head = (q->head + 1) % q->capacity;
    q->count--;

    pthread_mutex_unlock(&q->mutex);
    sem_post(&q->empty);
    return task;
}

static bool stats_init(SystemStats *s, int num_consumers) {
    s->produced_count = 0;
    s->processed_count = 0;
    s->unsafe_counter = 0;
    s->num_consumers = num_consumers;
    s->per_consumer = calloc((size_t)num_consumers, sizeof(int));
    if (!s->per_consumer) {
        return false;
    }
    if (pthread_mutex_init(&s->mutex, NULL) != 0) {
        free(s->per_consumer);
        s->per_consumer = NULL;
        return false;
    }
    return true;
}

static void stats_destroy(SystemStats *s) {
    pthread_mutex_destroy(&s->mutex);
    free(s->per_consumer);
    s->per_consumer = NULL;
}

static void stats_record_produced(SystemStats *s, bool demo_race) {
    if (demo_race) {
        int temp = s->unsafe_counter;
        usleep(1);
        s->unsafe_counter = temp + 1;
    }

    pthread_mutex_lock(&s->mutex);
    s->produced_count++;
    pthread_mutex_unlock(&s->mutex);
}

static void stats_record_processed(SystemStats *s, int consumer_id) {
    pthread_mutex_lock(&s->mutex);
    s->processed_count++;
    if (consumer_id >= 0 && consumer_id < s->num_consumers) {
        s->per_consumer[consumer_id]++;
    }
    pthread_mutex_unlock(&s->mutex);
}

static void *producer_thread(void *arg) {
    ProducerArgs *pargs = (ProducerArgs *)arg;

    for (int i = 0; i < pargs->tasks_to_produce; i++) {
        Task t;
        t.id = pargs->start_task_id + i;
        t.value = (t.id % 50) + 1;
        t.is_poison = false;

        queue_push(pargs->queue, t);
        stats_record_produced(pargs->stats, pargs->demo_race);
    }

    return NULL;
}

static void *consumer_thread(void *arg) {
    ConsumerArgs *cargs = (ConsumerArgs *)arg;

    while (true) {
        Task t = queue_pop(cargs->queue);
        if (t.is_poison) {
            break;
        }

        long long square = (long long)t.value * (long long)t.value;
        (void)square; /* Evita excesso de I/O em cargas grandes; imprime resumo no final */

        stats_record_processed(cargs->stats, cargs->id);
    }

    return NULL;
}

static void print_usage(const char *prog) {
    fprintf(stderr,
            "Uso: %s <produtores> <consumidores> <total_tarefas> <capacidade_fila> [--race]\n",
            prog);
}

static bool parse_args(int argc, char **argv, Config *cfg) {
    if (argc != 5 && argc != 6) {
        print_usage(argv[0]);
        return false;
    }

    errno = 0;
    cfg->num_producers = (int)strtol(argv[1], NULL, 10);
    cfg->num_consumers = (int)strtol(argv[2], NULL, 10);
    cfg->total_tasks = (int)strtol(argv[3], NULL, 10);
    cfg->queue_capacity = (int)strtol(argv[4], NULL, 10);
    cfg->demo_race = false;

    if (errno != 0 || cfg->num_producers <= 0 || cfg->num_consumers <= 0 ||
        cfg->total_tasks <= 0 || cfg->queue_capacity <= 0) {
        fprintf(stderr, "Erro: todos os parametros numericos devem ser inteiros > 0.\n");
        return false;
    }

    if (argc == 6) {
        if (strcmp(argv[5], "--race") == 0) {
            cfg->demo_race = true;
        } else {
            print_usage(argv[0]);
            return false;
        }
    }

    return true;
}

int main(int argc, char **argv) {
    Config cfg;
    if (!parse_args(argc, argv, &cfg)) {
        return EXIT_FAILURE;
    }

    TaskQueue queue;
    SystemStats stats;

    if (!queue_init(&queue, cfg.queue_capacity)) {
        fprintf(stderr, "Erro ao inicializar a fila.\n");
        return EXIT_FAILURE;
    }

    if (!stats_init(&stats, cfg.num_consumers)) {
        fprintf(stderr, "Erro ao inicializar as estatisticas.\n");
        queue_destroy(&queue);
        return EXIT_FAILURE;
    }

    pthread_t *producers = malloc((size_t)cfg.num_producers * sizeof(pthread_t));
    ProducerArgs *pargs = malloc((size_t)cfg.num_producers * sizeof(ProducerArgs));
    pthread_t *consumers = malloc((size_t)cfg.num_consumers * sizeof(pthread_t));
    ConsumerArgs *cargs = malloc((size_t)cfg.num_consumers * sizeof(ConsumerArgs));

    if (!producers || !pargs || !consumers || !cargs) {
        fprintf(stderr, "Erro de alocacao de memoria para threads.\n");
        free(producers);
        free(pargs);
        free(consumers);
        free(cargs);
        stats_destroy(&stats);
        queue_destroy(&queue);
        return EXIT_FAILURE;
    }

    struct timespec start_ts, end_ts;
    clock_gettime(CLOCK_MONOTONIC, &start_ts);

    int base = cfg.total_tasks / cfg.num_producers;
    int rem = cfg.total_tasks % cfg.num_producers;
    int next_id = 1;

    for (int i = 0; i < cfg.num_producers; i++) {
        int count = base + (i < rem ? 1 : 0);
        pargs[i].id = i;
        pargs[i].start_task_id = next_id;
        pargs[i].tasks_to_produce = count;
        pargs[i].queue = &queue;
        pargs[i].stats = &stats;
        pargs[i].demo_race = cfg.demo_race;
        next_id += count;

        if (pthread_create(&producers[i], NULL, producer_thread, &pargs[i]) != 0) {
            fprintf(stderr, "Erro ao criar thread produtora %d.\n", i);
            return EXIT_FAILURE;
        }
    }

    for (int i = 0; i < cfg.num_consumers; i++) {
        cargs[i].id = i;
        cargs[i].queue = &queue;
        cargs[i].stats = &stats;
        cargs[i].demo_race = cfg.demo_race;

        if (pthread_create(&consumers[i], NULL, consumer_thread, &cargs[i]) != 0) {
            fprintf(stderr, "Erro ao criar thread consumidora %d.\n", i);
            return EXIT_FAILURE;
        }
    }

    /* Aguarda que todos os produtores terminem de inserir as tarefas uteis */
    for (int i = 0; i < cfg.num_producers; i++) {
        pthread_join(producers[i], NULL);
    }

    /* Insere uma tarefa sentinela (poison pill) por cada consumidor para encerrar sem perder trabalho */
    for (int i = 0; i < cfg.num_consumers; i++) {
        Task poison = {.id = -1, .value = 0, .is_poison = true};
        queue_push(&queue, poison);
    }

    /* Aguarda que todos os consumidores processem as tarefas pendentes e terminem */
    for (int i = 0; i < cfg.num_consumers; i++) {
        pthread_join(consumers[i], NULL);
    }

    clock_gettime(CLOCK_MONOTONIC, &end_ts);
    double elapsed = elapsed_seconds(start_ts, end_ts);

    printf("=== Resumo da Execucao ===\n");
    printf("Produtores: %d | Consumidores: %d | Capacidade da fila: %d\n",
           cfg.num_producers, cfg.num_consumers, cfg.queue_capacity);
    printf("Tarefas produzidas: %d\n", stats.produced_count);
    printf("Tarefas processadas: %d\n", stats.processed_count);
    for (int i = 0; i < cfg.num_consumers; i++) {
        printf("  Consumidor %d: %d tarefas\n", i, stats.per_consumer[i]);
    }
    if (cfg.demo_race) {
        printf("[DEMO RACE] Contador sem mutex: %d (esperado: %d)\n",
               stats.unsafe_counter, stats.produced_count);
    }
    printf("Tempo total de execucao: %.6f s\n", elapsed);

    free(producers);
    free(pargs);
    free(consumers);
    free(cargs);
    stats_destroy(&stats);
    queue_destroy(&queue);

    return EXIT_SUCCESS;
}
