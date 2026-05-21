#include <kernel_planificacion.h>
#include <kernel_syscalls.h>
#include "utils/estructuras.h"

// globales
t_cola_mutex* cola_new;
t_cola_mutex* cola_ready;
t_cola_mutex* cola_execute;
t_cola_mutex* cola_exit;
t_cola_mutex* cola_block;
sem_t sem_hayReady;
sem_t sem_cpusDisponibles;
sem_t sem_hayNew;
sem_t sem_hayExit;
sem_t sem_timer;
t_cola_mutex* cola_cpus_libres;
t_list* colaMutex;

volatile int bsod_activo = 0;
pthread_mutex_t mutex_bsod = PTHREAD_MUTEX_INITIALIZER;
sem_t sem_cpus_terminadas;

void inicializar_planificacion(const char* path_proceso0, int socket_memory) {

    inicializar_colas();
    iniciarSemaforos();
    t_pcb* pcb0 = malloc(sizeof(t_pcb));
    pcb0->id                = 0;
    pcb0->prioridadOriginal = 0;
    pcb0->prioridadActual   = pcb0->prioridadOriginal;
    pcb0->estadoActual = ESTADO_NEW;
    pcb0->sem_cancelado = (sem_t) {0};

    pthread_mutex_lock(&mutex_socket_memory);
    enviar_path_proceso_a_memoria(path_proceso0, pcb0->id, socket_memory);
    pthread_mutex_unlock(&mutex_socket_memory);

    pthread_mutex_lock(&mutex_pendientes_memory);
    list_add(procesos_pendientes_memory, pcb0);
    pthread_mutex_unlock(&mutex_pendientes_memory);
}

void *planificador_largo_plazo(void* arg) {
    while(1) {
        sem_wait(&sem_hayNew);
        if (bsod_activo) return NULL;

        t_pcb* pcb = pop_cola_mutex(cola_new);
        cambiar_estado(pcb, cola_ready);
        sem_post(&sem_hayReady);

        // Si hay una CPU disponible pero el planificador corto plazo ya consumió sem_cpusDisponibles
        // antes de que este proceso llegara a ready, hay que reseñalizar porque
        // tomara la cpu como tomada y no le enviara nada. Esto lo resolvemos desde el otro lado
    }
    return NULL;
}

void *planificador_corto_plazo(void* config) {
    char* algoritmo = config_get_string_value(config, "PLANIFICATION_ALGORITHM");
    int quantum = config_get_int_value(config, "RR_QUANTUM");

    int algorithm_type;
    if (strcmp(algoritmo, "FIFO") == 0) {
        algorithm_type = ALGORITMO_FIFO;
    }
    else if (strcmp(algoritmo, "RR") == 0) algorithm_type = ALGORITMO_RR;
    else if (strcmp(algoritmo, "CMN") == 0) algorithm_type = ALGORITMO_CMN;
    else { log_error(logger, "Tipo inválido de algoritmo"); exit(EXIT_FAILURE); }

    switch(algorithm_type) {
        case ALGORITMO_FIFO: {
            planificar_por_fifo();
            break;
        }
        case ALGORITMO_RR: {
            planificar_por_rr(quantum);
            break;
        }
        case ALGORITMO_CMN: {
            //planificar_por_cmn();
            break;
        }
        default:
            log_warning(logger, "Algoritmo invalido");
    }

    return NULL;
}

void planificar_por_fifo() {
    while (1) {
        sem_wait(&sem_hayReady);
        if (bsod_activo) return;
        sem_wait(&sem_cpusDisponibles);
        if (bsod_activo) return;

        t_pcb* proceso = pop_cola_mutex(cola_ready);
        t_cpu* cpu     = pop_cola_mutex(cola_cpus_libres);

        cambiar_estado(proceso, cola_execute);
        enviar_a_cpu(proceso, cpu);
    }
}

void planificar_por_rr(int quantum_ms) {
    while (1) {
        sem_wait(&sem_hayReady);
        if (bsod_activo) return;
        sem_wait(&sem_cpusDisponibles);
        if (bsod_activo) return;

        t_pcb* proceso = pop_cola_mutex(cola_ready);
        t_cpu* cpu     = pop_cola_mutex(cola_cpus_libres);

        cambiar_estado(proceso, cola_execute);
        enviar_a_cpu_rr(proceso, cpu, quantum_ms);
    }
}

void* hilo_timer(void* arg) {
    t_timer_args* args = (t_timer_args*) arg;
    uint32_t pid = args->pcb->id;

    usleep(args->quantum_ms);

    if (sem_trywait(&args->pcb->sem_cancelado) != 0) {
        // solo interrumpir si el proceso sigue activo (no en EXIT)
        t_pcb* pcb = buscar_pcb_por_pid(pid);
        if (pcb != NULL && pcb->estadoActual != ESTADO_EXIT) {
            uint32_t motivo = OP_INT_QUANTUM;
            t_paquete* p = crear_paquete();
            p->codigo_operacion = OP_INTERRUPTION;
            //log_info(logger, "## (%u) - Desalojado por fin de quantum", pid);
            agregar_a_paquete(p, &motivo,  sizeof(uint32_t));
            agregar_a_paquete(p, &pid,     sizeof(uint32_t));
            enviar_paquete(p, args->socket_cpu);
            eliminar_paquete(p);
        }
    }

    free(args);
    return NULL;
}

void enviar_a_cpu_rr(t_pcb* pcb, t_cpu* cpu, int quantum_ms) {
    cpu->estaOcupada = true;

    while (sem_trywait(&pcb->sem_cancelado) == 0);

    t_timer_args* args = malloc(sizeof(t_timer_args));
    args->pcb        = pcb;
    args->socket_cpu = cpu->socket;
    args->quantum_ms = quantum_ms;

    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_ENVIAR_PID;
    agregar_a_paquete(p, &pcb->id, sizeof(uint32_t));
    enviar_paquete(p, cpu->socket);
    eliminar_paquete(p);

    pthread_t tid;
    pthread_create(&tid, NULL, hilo_timer, (void*) args);
    pthread_detach(tid);
}

void enviar_a_cpu(t_pcb* pcb, t_cpu* cpu) {
    sem_post(&pcb->sem_cancelado); // cancela timer RR previo si había uno
    cpu->estaOcupada = true;

    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_ENVIAR_PID;
    agregar_a_paquete(p, &pcb->id, sizeof(uint32_t));
    enviar_paquete(p, cpu->socket);
    eliminar_paquete(p);
}

void sacar_pcb_de_cola(t_cola_mutex* cola, t_pcb* pcb) {
    if (!cola || !pcb) return;

    pthread_mutex_lock(&cola->mutex);
    list_remove_element(cola->cola->elements, pcb);
    pthread_mutex_unlock(&cola->mutex);
}

void cambiar_estado(t_pcb* proceso, t_cola_mutex* cola_destino) {
    t_cola_mutex* cola_origen = obtener_cola_por_estado(proceso->estadoActual);

    //esto es para el caso en donde el pcb no se encuentre al comienzo de la cola
    //mas que nada cuando tengamos que pasarlo de block a ready y puede que no este al comienzo
    //pero como esta ahora podria generar una condicion de carrera si dos hilos tratan de acceder a la cola... 
    //asi que hay que ver de una mejor solucion, esta es provisoria xd
    if (cola_origen && cola_origen != cola_destino) {
        sacar_pcb_de_cola(cola_origen, proceso);
    }

    log_info(logger, "## (%d) Pasa del estado %s al estado %s",
        proceso->id,
        estado_a_string(proceso->estadoActual),
        estado_a_string(cola_destino->tipo_estado));

    proceso->estadoActual = cola_destino->tipo_estado;
    push_cola_mutex(cola_destino, proceso);

    // nos ahorramos la repeticion de logica de hacerlo en cada lugar donde se cambia el estado si entra a la lista de proc bloqueados.
    // tratando de hacer el tarara de leo para no ser un tiriri (claramente no nos salio)
    if (cola_destino->tipo_estado == ESTADO_BLOCK) {
        notificar_bloqueo_a_memory(proceso->id);
    }
}

void notificar_bloqueo_a_memory(uint32_t pid) {
    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_BLOQUEAR_PROCESO;
    agregar_a_paquete(p, &pid, sizeof(uint32_t));
    pthread_mutex_lock(&mutex_socket_memory);
    enviar_paquete(p, socket_memory_peticiones);
    pthread_mutex_unlock(&mutex_socket_memory);
    eliminar_paquete(p);
}

t_cola_mutex* inicializar_cola_mutex() {
    t_cola_mutex* cola_mutex = malloc(sizeof(t_cola_mutex));
    cola_mutex->cola = queue_create();
    pthread_mutex_init(&(cola_mutex->mutex), NULL);
    return cola_mutex;
}

void push_cola_mutex(t_cola_mutex* cola_mutex, void* info) {
    pthread_mutex_lock(&(cola_mutex->mutex));
    queue_push(cola_mutex->cola, info);
    pthread_mutex_unlock(&(cola_mutex->mutex));
}

void* pop_cola_mutex(t_cola_mutex* cola_mutex) {
    pthread_mutex_lock(&(cola_mutex->mutex));
    void* info = queue_pop(cola_mutex->cola);
    pthread_mutex_unlock(&(cola_mutex->mutex));
    return info;
}

void inicializar_colas() {
    cola_new = inicializar_cola_mutex();
    cola_new->tipo_estado = ESTADO_NEW;

    cola_ready = inicializar_cola_mutex();
    cola_ready->tipo_estado = ESTADO_READY;

    cola_execute = inicializar_cola_mutex();
    cola_execute->tipo_estado = ESTADO_EXEC;

    cola_exit = inicializar_cola_mutex();
    cola_exit->tipo_estado = ESTADO_EXIT;

    cola_block = inicializar_cola_mutex();
    cola_block->tipo_estado = ESTADO_BLOCK;

    cola_cpus_libres = inicializar_cola_mutex();
    // cola_cpus_libres no tiene estado, no es una cola de procesos
}

void iniciarSemaforos() {
    sem_init(&sem_hayReady, 0, 0);
    sem_init(&sem_cpusDisponibles, 0, 0);
    sem_init(&sem_hayNew, 0, 0);
    sem_init(&sem_timer, 0, 0);
}

void destruir_cola_mutex(t_cola_mutex* cola) {
    if (!cola) return;
    queue_destroy_and_destroy_elements(cola->cola, free);
    pthread_mutex_destroy(&cola->mutex);
    free(cola);
}

void destruir_cola_mutex_sin_elementos(t_cola_mutex* cola) {
    if (!cola) return;
    queue_destroy(cola->cola);
    pthread_mutex_destroy(&cola->mutex);
    free(cola);
}

void liberar_colas() {
    destruir_cola_mutex(cola_new);
    destruir_cola_mutex(cola_ready);
    destruir_cola_mutex(cola_execute);
    destruir_cola_mutex_sin_elementos(cola_cpus_libres);
    destruir_cola_mutex(cola_exit);
    destruir_cola_mutex(cola_block);

    cola_new = cola_ready = cola_execute = cola_cpus_libres = cola_exit = cola_block = NULL;

    if (io_stdin) {
        list_destroy_and_destroy_elements(io_stdin, free);
        io_stdin = NULL;
    }
}

void manejar_bsod(int socket) {
    pthread_mutex_lock(&mutex_bsod);
    if (bsod_activo) {
        pthread_mutex_unlock(&mutex_bsod);
        return;
    }
    bsod_activo = 1;
    pthread_mutex_unlock(&mutex_bsod);

    pthread_mutex_lock(&mutexCPUsConectados);
    int cantidad = list_size(listaCPUsConectados);
    sem_init(&sem_cpus_terminadas, 0, 0);

    for (int i = 0; i < cantidad; i++) {
        t_cpu* cpu = list_get(listaCPUsConectados, i);
        t_paquete* p = crear_paquete();
        p->codigo_operacion = OP_INTERRUPTION;
        uint32_t motivo = OP_INT_BSOD;
        uint32_t pid = 68; //provisorio
        agregar_a_paquete(p, &motivo, sizeof(uint32_t));
        agregar_a_paquete(p, &pid,     sizeof(uint32_t));
        enviar_paquete(p, cpu->socket);
        eliminar_paquete(p);
    }
    pthread_mutex_unlock(&mutexCPUsConectados);

    for (int i = 0; i < cantidad; i++) {
        sem_wait(&sem_cpus_terminadas);
    }

    finalizar_todos_los_procesos(socket);

    log_info(logger, "Kernel Scheduler finalizando por BSOD");
    exit(EXIT_SUCCESS);
}

void finalizar_todos_los_procesos(int socket) {
    t_pcb* pcb;

    while (!queue_is_empty(cola_execute->cola)) {
        pcb = pop_cola_mutex(cola_execute);
        finalizar_proceso(pcb, socket);
    }

    while (!queue_is_empty(cola_ready->cola)) {
        pcb = pop_cola_mutex(cola_ready);
        finalizar_proceso(pcb, socket);
    }

    while (!queue_is_empty(cola_new->cola)) {
        pcb = pop_cola_mutex(cola_new);
        finalizar_proceso(pcb, socket);
    }

    while (!queue_is_empty(cola_block->cola)) {
        pcb = pop_cola_mutex(cola_block);
        finalizar_proceso(pcb, socket);
    }
}

void finalizar_proceso(t_pcb* pcb, int socket) {
    t_paquete* p = crear_paquete();
    p->codigo_operacion = OP_FINALIZAR_PROCESO;
    agregar_a_paquete(p, &pcb->id, sizeof(uint32_t));
    enviar_paquete(p, socket);
    eliminar_paquete(p);

    log_info(logger, "## (%d) finalizó su ejecución con motivo de BSOD", pcb->id);
    cambiar_estado(pcb, cola_exit);
    free(pcb);
}

t_cola_mutex* obtener_cola_por_estado(estado estado) {
    switch(estado) {
        case ESTADO_NEW:   return cola_new;
        case ESTADO_READY: return cola_ready;
        case ESTADO_EXEC:  return cola_execute;
        case ESTADO_EXIT:  return cola_exit;
        case ESTADO_BLOCK: return cola_block;
        default:
            log_error(logger, "Estado desconocido: %d", estado);
            return NULL;
    }
}

const char* estado_a_string(estado e) {
    switch(e) {
        case ESTADO_NEW:   return "NEW";
        case ESTADO_READY: return "READY";
        case ESTADO_EXEC:  return "EXEC";
        case ESTADO_EXIT:  return "EXIT";
        case ESTADO_BLOCK: return "BLOCK";
        default:           return "DESCONOCIDO";
    }
}

void planificar(const char* ruta_config, const char* path_proceso, int socket_memory) {

    t_config* config = config_create((char*)ruta_config);
    if(!config){ fprintf(stderr, "No pude abrir %s\n", ruta_config); exit(EXIT_FAILURE); }

    inicializar_planificacion(path_proceso, socket_memory);

    pthread_t hilo_plp, hilo_pcp;

    pthread_create(&hilo_plp, NULL, planificador_largo_plazo, NULL);
    pthread_create(&hilo_pcp, NULL, planificador_corto_plazo, (void*) config);

    pthread_detach(hilo_plp);
    pthread_detach(hilo_pcp);
}

void enviar_path_proceso_a_memoria(const char* path, uint32_t id_proceso, int socket_memory) {
    log_info(logger, "Enviando proceso %u con path '%s' al Memory", id_proceso, path);
    t_paquete* paquete = crear_paquete();
    paquete->codigo_operacion = OP_ENVIAR_PROCESO_NUEVO;
    agregar_a_paquete(paquete, &id_proceso, sizeof(uint32_t));
    agregar_a_paquete(paquete, path, strlen(path) + 1);
    enviar_paquete(paquete, socket_memory);
    eliminar_paquete(paquete);
}

void replanificar(int pid) {
    t_pcb* pcb = buscar_pcb_por_pid(pid);
    if (pcb) {
        cambiar_estado(pcb, cola_ready);
        sem_post(&sem_hayReady);
    }
}
