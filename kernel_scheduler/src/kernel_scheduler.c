#include <signal.h>
#include <commons/config.h>
#include <commons/log.h>
#include <pthread.h>
#include <utils/hello.h>
#include <utils/protocolo.h>
#include <stdint.h>
#include <utils/estructuras.h>

#include <kernel_scheduler_desconexion.h>
#include <kernel_planificacion.h>
#include <kernel_syscalls.h>

t_config *cfg = NULL;

int fd_servidor = -1;

// FIX 1: dos sockets separados para Memory, declarados globalmente
int socket_memory_peticiones = 0;
int socket_memory_avisos     = 0;

static void uso(const char* prog){
    fprintf(stderr, "Uso: %s <kernel_scheduler.config> <path_proceso_inicial>\n", prog);
}

static int correr = 1;
static pthread_mutex_t mutex_cerrar = PTHREAD_MUTEX_INITIALIZER;
static int ya_cerrado = 0;

void cerrar_servidor()
{
    pthread_mutex_lock(&mutex_cerrar);
    if (ya_cerrado) {
        pthread_mutex_unlock(&mutex_cerrar);
        return;
    }
    ya_cerrado = 1;
    pthread_mutex_unlock(&mutex_cerrar);

    correr = 0;

    if (fd_servidor > 0) {
        shutdown(fd_servidor, SHUT_RDWR);
        close(fd_servidor);
        fd_servidor = -1;
    }

    // FIX 2: cerrar ambos sockets de Memory correctamente
    if (socket_memory_peticiones > 0) {
        shutdown(socket_memory_peticiones, SHUT_RDWR);
        close(socket_memory_peticiones);
        socket_memory_peticiones = -1;
    }

    if (socket_memory_avisos > 0) {
        shutdown(socket_memory_avisos, SHUT_RDWR);
        close(socket_memory_avisos);
        socket_memory_avisos = -1;
    }

    if (listaCPUsConectados) {
        list_destroy_and_destroy_elements(listaCPUsConectados, destruir_cpu);
        listaCPUsConectados = NULL;
    }

    if (listaIOs) {
        list_destroy_and_destroy_elements(listaIOs, destruir_io);
        listaIOs = NULL;
    }

    if (cfg) {
        config_destroy(cfg);
        cfg = NULL;
    }

    liberar_colas();

    if (logger) {
        log_info(logger, "KERNEL SCHEDULER cerrado correctamente.");
        log_destroy(logger);
        logger = NULL;
    }
}

void sigint(int signum) {
    log_info(logger, "Cerrando KERNEL SCHEDULER por SIGINT...");
    correr = 0;
    cerrar_servidor();
    exit(EXIT_SUCCESS);
}

// -----------------------------------------------------------------------
// Hilo que atiende el socket de PETICIONES hacia Memory
// (respuestas a solicitudes que el scheduler inicia: contextos, stdout, etc.)
// -----------------------------------------------------------------------
uint32_t pid_stdin_pendiente = 0;
pthread_mutex_t mutex_stdin_pendiente = PTHREAD_MUTEX_INITIALIZER;
void *atender_servidor_peticiones(void *arg) {
    int sock = (intptr_t) arg;

    while (1) {
        log_info(logger, "DEBUG atender_servidor_peticiones: esperando operacion...");
        int op = recibir_operacion(sock);
        log_info(logger, "DEBUG atender_servidor_peticiones: recibi op=%d", op);

        if (op <= 0) {
            if (correr) {
                log_error(logger, "Conexión cerrada por el Kernel Memory (peticiones)");
                cerrar_servidor();
                exit(EXIT_FAILURE);
            }
            break;
        }

        switch (op) {
            case OP_CONTEXTO_ACTUALIZADO: {
                //sem_post(&sem_cpusDisponibles);
                break;
            }
            case OP_CONTEXTO_CREADO: {
                log_info(logger, "DEBUG: recibí OP_CONTEXTO_CREADO");
                t_list* campos = recibir_paquete(sock);
                if (!campos || list_size(campos) < 1) {
                    log_error(logger, "OP_CONTEXTO_CREADO sin payload");
                    if (campos) list_destroy_and_destroy_elements(campos, free);
                    break;
                }
                uint32_t pid_creado = *(uint32_t*) list_get(campos, 0);
                list_destroy_and_destroy_elements(campos, free);
                confirmar_proceso_creado(pid_creado);
                break;
            }
            case OP_DATOS_STDOUT: {
                t_list* campos_respuesta = recibir_paquete(sock);
                int   tamanio_respuesta = *(int*)  list_get(campos_respuesta, 0);
                char* contenido         = (char*) list_get(campos_respuesta, 1);

                pthread_mutex_lock(&mutex_stdout_pendiente);
                uint32_t pid = pid_stdout_pendiente;
                pthread_mutex_unlock(&mutex_stdout_pendiente);

                t_io* io = buscar_io_por_tipo(OP_TIPO_STDOUT);
                if (io) {
                    t_paquete* p = crear_paquete();
                    p->codigo_operacion = OP_TIPO_STDOUT;
                    agregar_a_paquete(p, &pid, sizeof(uint32_t));
                    agregar_a_paquete(p, contenido, tamanio_respuesta);
                    enviar_paquete(p, io->socket);
                    eliminar_paquete(p);
                }

                list_destroy_and_destroy_elements(campos_respuesta, free);
                break;
            }
            case OP_ESCRITURA_STDIN: {
                t_list* campos = recibir_paquete(sock);
                //km manda solo un string de confirmación, no necesitamos el contenido :c bue pero lo podrían leer
                pthread_mutex_lock(&mutex_stdin_pendiente);
                uint32_t pid = pid_stdin_pendiente;
                pid_stdin_pendiente = 0;
                pthread_mutex_unlock(&mutex_stdin_pendiente);

                log_info(logger, "## (%u) STDIN escrito en Memory - pasa a READY", pid);
                replanificar(pid);

                list_destroy_and_destroy_elements(campos, free);
                break;
            }
            default:
                log_warning(logger, "Operación desconocida (%d) en sock peticiones=%d", op, sock);
                break;
        }
    }

    liberar_conexion(sock);
    return NULL;
}

// -----------------------------------------------------------------------
// FIX 3: firma correcta (void* arg) y return NULL al final
// Hilo que atiende el socket de AVISOS desde Memory
// (notificaciones que Memory inicia: corrupciones, BSOD, etc.)
// -----------------------------------------------------------------------
void *atender_servidor_avisos(void *arg) {
    int sock = (intptr_t) arg;

    while (1) {
        log_info(logger, "DEBUG atender_servidor_avisos: esperando operacion...");
        int op = recibir_operacion(sock);
        log_info(logger, "DEBUG atender_servidor_avisos: recibi op=%d", op);

        if (op <= 0) {
            if (correr) {
                log_error(logger, "Conexión cerrada por el Kernel Memory (avisos)");
                cerrar_servidor();
                exit(EXIT_FAILURE);
            }
            break;
        }

        switch (op) {
            case OP_ATENDER_CORRUPCION: {
                manejar_bsod(sock);
                cerrar_servidor();
                break;
            }
            case OP_TAMANIO_MEMORIA_ACTUALIZADO: {
                log_info(logger, "Tamaño de memoria actualizado");
                break;
            }
            case OP_MEM_ALLOC_OK: {
                log_info(logger, "Memoria asignada correctamente");
                break;
            }
            case OP_MEM_ALLOC_FAIL: {
                log_error(logger, "Fallo al asignar memoria");
                break;
            }
            case OP_MEM_FREE_OK: {
                log_info(logger, "Memoria liberada correctamente");
                break;
            }
            case OP_MEM_FREE_FAIL: {
                log_error(logger, "Fallo al liberar memoria");
                break;
            }
            default:
                log_warning(logger, "Operación desconocida (%d) en sock avisos=%d", op, sock);
                break;
        }
    }

    return NULL;
}


// -----------------------------------------------------------------------
// Atiende todos los mensajes de una CPU ya registrada
// -----------------------------------------------------------------------
void* atender_cliente_cpu(void* arg) {
    int sock = (intptr_t) arg;

    while (1) {
        int op = recibir_operacion(sock);
        if (op <= 0) {
            log_info(logger, "CPU desconectada (sock=%d)", sock);
            manejar_desconexion_cpu(sock);
            shutdown(sock, SHUT_RDWR);
            close(sock);
            break;
        }

        switch (op) {
            case OP_SYSCALL_MAS_CONTEXTO: {
                t_list* campos = recibir_paquete(sock);

                uint32_t pid = *(uint32_t*) list_get(campos, 0);
                tipo_instruccion tipo_syscall = *(tipo_instruccion*) list_get(campos, 1);

                log_info(logger, "## (%u) - Solicitó syscall: %s", pid, syscall_a_string(tipo_syscall));

                t_pcb* pcb = buscar_pcb_por_pid(pid);
                if (pcb) {
                    sem_post(&pcb->sem_cancelado);
                }

                //indice donde empieza el contexto segun el tipo de syscall que sea
                int indice_contexto;
                switch (tipo_syscall) {
                    case INSTR_EXIT:
                        indice_contexto = 2;
                        break;
                    case INSTR_MUTEX_CREATE:
                    case INSTR_MUTEX_LOCK:
                    case INSTR_MUTEX_UNLOCK:
                    case INSTR_MEM_FREE:
                    case INSTR_SLEEP:
                        indice_contexto = 3; // 1 operando string
                        break;
                    case INSTR_STDIN:
                    case INSTR_STDOUT:
                    case INSTR_INIT_PROC:
                    case INSTR_MEM_ALLOC:
                        indice_contexto = 4; // 2 operandos
                        break;
                    default:
                        indice_contexto = 2;
                        break;
                }

                //leemos el contexto y copiamos los datos para evitar double free
                uint32_t* pid_contexto_copia = malloc(sizeof(uint32_t));
                *pid_contexto_copia = *(uint32_t*) list_get(campos, indice_contexto);

                t_registros* registros_copia = malloc(sizeof(t_registros));
                memcpy(registros_copia, list_get(campos, indice_contexto + 1), sizeof(t_registros));

                int cantidad_segmentos = *(int*) list_get(campos, indice_contexto + 2);
                int* cantidad_segmentos_copia = malloc(sizeof(int));
                *cantidad_segmentos_copia = cantidad_segmentos;

                t_list* campos_contexto = list_create();
                list_add(campos_contexto, pid_contexto_copia);
                list_add(campos_contexto, registros_copia);
                list_add(campos_contexto, cantidad_segmentos_copia);
                for (int i = 0; i < cantidad_segmentos; i++) {
                    t_segmento* segmentos_copia = malloc(sizeof(t_segmento));
                    memcpy(segmentos_copia, list_get(campos, indice_contexto + 3 + i), sizeof(t_segmento));
                    list_add(campos_contexto, segmentos_copia);
                }

                //mandamos contexto a Memory, ya que enviar_contexto_a_memory destruye campos_contexto
                enviar_contexto_a_memory(campos_contexto, socket_memory_peticiones);

                switch (tipo_syscall) {
                    case INSTR_STDIN:
                    case INSTR_STDOUT:
                    case INSTR_SLEEP: {
                        t_pcb* pcb = buscar_pcb_por_pid(pid);
                        if (pcb) cambiar_estado(pcb, cola_block);
                        break;
                    }
                    default:
                        break;
                }

                //liberamos la cpu luego de recibir una syscall asi puede ser ejecutando otro proceso de haberlo
                t_cpu* cpu_liberada = buscar_cpu_por_socket(sock);
                if (cpu_liberada) {
                    cpu_liberada->estaOcupada = false;
                    push_cola_mutex(cola_cpus_libres, cpu_liberada);
                    sem_post(&sem_cpusDisponibles);
                }

                switch (tipo_syscall) {
                    case INSTR_INIT_PROC: {
                        char*    path      = (char*)    list_get(campos, 2);
                        uint32_t prioridad = (uint32_t) atoi((char*) list_get(campos, 3));
                        crear_proceso(path, prioridad, socket_memory_peticiones);
                        if (pcb) {
                            cambiar_estado(pcb, cola_ready);
                            sem_post(&sem_hayReady);
                        }
                        break;
                    }
                    case INSTR_STDIN:
                        manejar_IO_STDIN(campos, pid, socket_memory_peticiones);
                        break;
                    case INSTR_STDOUT:
                        manejar_IO_STDOUT(campos, pid, socket_memory_peticiones);
                        break;
                    case INSTR_SLEEP:
                        manejar_IO_SLEEP(campos, pid);
                        break;
                    case INSTR_EXIT:
                        finalizar_proceso_syscall(pid, socket_memory_peticiones);
                        break;
                    case INSTR_MUTEX_CREATE: {
                        char* nombre_mutex = (char*) list_get(campos, 2);
                        crear_mutex(nombre_mutex);
                        if (pcb) {
                            cambiar_estado(pcb, cola_ready);
                            sem_post(&sem_hayReady);
                        }
                        break;
                    }
                    case INSTR_MUTEX_LOCK: {
                        char* nombre_mutex = (char*) list_get(campos, 2);
                        bool fue_bloqueado = bloquear_mutex(nombre_mutex, pid);
                        if (!fue_bloqueado) replanificar(pid);
                        break;
                    }
                    case INSTR_MUTEX_UNLOCK: {
                        char* nombre_mutex = (char*) list_get(campos, 2);
                        desbloquear_mutex(nombre_mutex);
                        replanificar(pid);
                        break;
                    }
                    case INSTR_MEM_ALLOC: {
                        const char* str_id_segmento = (char*) list_get(campos, 2);
                        const char* str_tamanio = (char*) list_get(campos, 3);
                        uint32_t id_segmento = (uint32_t) atoi(str_id_segmento);
                        uint32_t tamanio     = (uint32_t) atoi(str_tamanio);

                        manejar_mem_alloc(pid, id_segmento, tamanio, socket_memory_peticiones);
                        break;
                    }
                    case INSTR_MEM_FREE: {
                        const char* str_dir_logica = (char*) list_get(campos, 2);
                        uint32_t dir_logica = (uint32_t) atoi(str_dir_logica);
                        manejar_mem_free(pid, dir_logica, socket_memory_peticiones);
                        break;
                    }
                    default:
                        log_warning(logger, "Syscall desconocida (%d)", tipo_syscall);
                        break;
                }

                list_destroy_and_destroy_elements(campos, free);
                break;
            }
            case OP_INT_QUANTUM: {
                t_list* campos = recibir_paquete(sock);
                uint32_t pid = *(uint32_t*) list_get(campos, 0);

                t_cpu* cpu_liberada = buscar_cpu_por_socket(sock);
                if (cpu_liberada) {
                    cpu_liberada->estaOcupada = false;
                    push_cola_mutex(cola_cpus_libres, cpu_liberada);
                    sem_post(&sem_cpusDisponibles);
                }

                log_info(logger, "## (%u) - Desalojado por fin de quantum", pid);
                
                // solo replanificar si el proceso sigue vivo
                t_pcb* pcb = buscar_pcb_por_pid(pid);
                if (pcb != NULL && pcb->estadoActual != ESTADO_EXIT) {
                    replanificar(pid);
                }

                list_destroy_and_destroy_elements(campos, free);
                break;
            }
            case OP_INT_BSOD: {
                t_list* campos = recibir_paquete(sock);
                list_destroy_and_destroy_elements(campos, free);
                sem_post(&sem_cpus_terminadas);
                break;
            }
            default: {
                log_warning(logger, "Operación CPU desconocida (%d) en sock=%d", op, sock);
                break;
            }
        }
    }

    return NULL;
}

// -----------------------------------------------------------------------
// Atiende todos los mensajes de un IO ya registrado
// -----------------------------------------------------------------------
void* atender_cliente_io(void* arg) {
    int sock = (intptr_t) arg;

    while (1) {
        int op = recibir_operacion(sock);
        if (op <= 0) {
            log_info(logger, "IO desconectado (sock=%d)", sock);
            manejar_desconexion_io(sock);
            shutdown(sock, SHUT_RDWR);
            close(sock);
            break;
        }

        if (op == OP_BYE_IO) {
            manejar_chau_io(sock, socket_memory_peticiones);
        } else {
            log_warning(logger, "Operación IO desconocida (%d) en sock=%d", op, sock);
        }
    }

    return NULL;
}

// -----------------------------------------------------------------------
// Handshake inicial con cada cliente que se conecta al servidor.
// Solo identifica al cliente y lo registra; NO acepta nuevas conexiones
// (eso es exclusivo del loop en main).
// -----------------------------------------------------------------------
void *atender_cliente(void *arg)
{
    int sock = (intptr_t) arg;

    int op = recibir_operacion(sock);
    if (op <= 0) {
        log_info(logger, "Cliente se desconecta antes (sock=%d)", sock);
        shutdown(sock, SHUT_RDWR);
        close(sock);
        return NULL;
    }

    switch (op) {
        case OP_HELLO_IO: {
            int op2 = recibir_operacion(sock);
            if (op2 != OP_ID_IO) {
                log_error(logger, "ERROR: IO no envió su tipo e ID (sock=%d)", sock);
                shutdown(sock, SHUT_RDWR);
                close(sock);
                return NULL;
            }

            t_list* valores = recibir_paquete(sock);
            int      op_tipo = *(int*)      list_get(valores, 0);
            uint32_t id_io   = *(uint32_t*) list_get(valores, 1);
            list_destroy_and_destroy_elements(valores, free);

            switch (op_tipo) {
                case OP_TIPO_SLEEP:
                    log_info(logger, "Me llegó un IO de tipo SLEEP (id=%u)", id_io);
                    break;
                case OP_TIPO_STDIN:
                    log_info(logger, "Me llegó un IO de tipo STDIN (id=%u)", id_io);
                    break;
                case OP_TIPO_STDOUT:
                    log_info(logger, "Me llegó un IO de tipo STDOUT (id=%u)", id_io);
                    break;
                default:
                    log_error(logger, "Error: tipo de IO inválido (sock=%d)", sock);
                    shutdown(sock, SHUT_RDWR);
                    close(sock);
                    return NULL;
            }

            t_io *io = malloc(sizeof(t_io));
            io->socket = sock;
            io->tipo   = op_tipo;
            io->id     = id_io;

            pthread_mutex_lock(&mutexListaIOs);
            list_add(listaIOs, io);
            pthread_mutex_unlock(&mutexListaIOs);

            // FIX 4: el hilo queda vivo atendiendo mensajes de este IO.
            // NO se llama a esperar_cliente() aquí; eso lo hace main.
            atender_cliente_io((void*)(intptr_t) sock);
            break;
        }

        case OP_HELLO_CPU: {
            uint32_t op2 = recibir_operacion(sock);
            if (op2 != OP_CPU_ID) {
                log_error(logger, "Error: CPU no envió OP_CPU_ID (sock=%d)", sock);
                shutdown(sock, SHUT_RDWR);
                close(sock);
                return NULL;
            }

            t_list* valores = recibir_paquete(sock);
            uint32_t id_cpu = *(uint32_t*) list_get(valores, 0);
            list_destroy_and_destroy_elements(valores, free);

            t_cpu *cpu = malloc(sizeof(t_cpu));
            cpu->socket     = sock;
            cpu->id         = id_cpu;
            cpu->estaOcupada = false;

            pthread_mutex_lock(&mutexCPUsConectados);
            list_add(listaCPUsConectados, cpu);
            pthread_mutex_unlock(&mutexCPUsConectados);

            push_cola_mutex(cola_cpus_libres, cpu);
            sem_post(&sem_cpusDisponibles);

            if (queue_size(cola_ready->cola) > 0) {
                sem_post(&sem_hayReady);
            }

            log_info(logger, "## CPU %d Conectada", id_cpu);

            // FIX 4 (igual que IO): el hilo queda atendiendo mensajes de esta CPU.
            // NO se llama a esperar_cliente() aquí; eso lo hace main.
            atender_cliente_cpu((void*)(intptr_t) sock);
            break;
        }

        default:
            log_warning(logger, "Operación HELLO desconocida (%d) en sock=%d", op, sock);
            shutdown(sock, SHUT_RDWR);
            close(sock);
            return NULL;
    }

    // El socket ya fue cerrado dentro de atender_cliente_cpu/io al desconectarse
    return NULL;
}

const char* syscall_a_string(tipo_instruccion tipo) {
    switch (tipo) {
        case INSTR_EXIT:         return "EXIT";
        case INSTR_MUTEX_CREATE: return "MUTEX_CREATE";
        case INSTR_MUTEX_LOCK:   return "MUTEX_LOCK";
        case INSTR_MUTEX_UNLOCK: return "MUTEX_UNLOCK";
        case INSTR_MEM_FREE:     return "MEM_FREE";
        case INSTR_SLEEP:        return "SLEEP";
        case INSTR_STDIN:        return "STDIN";
        case INSTR_STDOUT:       return "STDOUT";
        case INSTR_INIT_PROC:    return "INIT_PROC";
        case INSTR_MEM_ALLOC:    return "MEM_ALLOC";
        default:                 return "DESCONOCIDA";
    }
}

// -----------------------------------------------------------------------
// main
// -----------------------------------------------------------------------
int main(int argc, char** argv){
    if (argc < 3) { uso(argv[0]); return EXIT_FAILURE; }

    const char* ruta_cfg      = argv[1];
    const char* path_proceso0 = argv[2];

    cfg = config_create((char*) ruta_cfg);
    if (!cfg) { fprintf(stderr, "No pude abrir %s\n", ruta_cfg); return EXIT_FAILURE; }

    char* ip_memory     = config_get_string_value(cfg, "IP_MEMORY");
    char* puerto_memory = config_get_string_value(cfg, "PUERTO_MEMORY");

    logger = log_create("kernel_scheduler.log", "SCHEDULER", true, LOG_LEVEL_DEBUG);

    // FIX 5: conectar los dos sockets y verificar ambos
    socket_memory_peticiones = crear_conexion(ip_memory, puerto_memory);
    socket_memory_avisos     = crear_conexion(ip_memory, puerto_memory);

    if (socket_memory_peticiones < 0 || socket_memory_avisos < 0) {
        log_error(logger, "No pude conectar al Kernel Memory %s:%s", ip_memory, puerto_memory);
        config_destroy(cfg);
        log_destroy(logger);
        return EXIT_FAILURE;
    }

    log_info(logger, "## Conectado a Kernel Memory. IP: %s, Puerto: %s", ip_memory, puerto_memory);

    // handshake socket avisos :'v
    int op_avisos = OP_HELLO_SCHEDULER_AVISOS;
    send(socket_memory_avisos, &op_avisos, sizeof(op_avisos), 0);

    // --- Handshake socket PETICIONES ---
    int op_peticiones = OP_HELLO_SCHEDULER_PETICIONES;
    send(socket_memory_peticiones, &op_peticiones, sizeof(op_peticiones), 0);
    listaCPUsConectados = list_create();
    listaIOs            = list_create();

    inicializar_syscalls();

    // FIX 6: pasar el socket correcto a cada hilo
    pthread_t hilo_avisos;
    pthread_t hilo_peticiones;
    pthread_create(&hilo_avisos,     NULL, atender_servidor_avisos,     (void*)(intptr_t) socket_memory_avisos);
    pthread_create(&hilo_peticiones, NULL, atender_servidor_peticiones, (void*)(intptr_t) socket_memory_peticiones);
    pthread_detach(hilo_avisos);
    pthread_detach(hilo_peticiones);

    log_info(logger, "Iniciando servidor Kernel Scheduler...");

    char* puerto = config_get_string_value(cfg, "PUERTO_ESCUCHA");
    fd_servidor = iniciar_servidor(puerto);
    if (fd_servidor < 0) {
        log_error(logger, "Error al crear servidor");
        log_destroy(logger);
        return EXIT_FAILURE;
    }

    log_info(logger, "Servidor escuchando en puerto %s", puerto);
    signal(SIGINT, sigint);

    planificar(ruta_cfg, path_proceso0, socket_memory_peticiones);

    // Loop principal: solo acepta conexiones nuevas y delega a hilos
    while (correr) {
        int socket_cliente = esperar_cliente(fd_servidor);
        if (socket_cliente < 0) {
            if (!correr) break;
            continue;
        }

        pthread_t hilo;
        pthread_create(&hilo, NULL, atender_cliente, (void*)(intptr_t) socket_cliente);
        pthread_detach(hilo);
    }

    cerrar_servidor();
    return EXIT_SUCCESS;
}