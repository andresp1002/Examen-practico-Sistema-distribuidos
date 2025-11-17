import multiprocessing
import threading
import time
import random
from datetime import datetime

class TaskProcessor:
    def __init__(self):
        # Contador compartido para procesos
        self.tasks_completed_processes = multiprocessing.Value('i', 0)
        # Lock para hilos
        self.thread_lock = threading.Lock()
        # Contador para hilos
        self.tasks_completed_threads = 0
        
    def process_task(self, task_id, difficulty):
        """
        Simula procesamiento de tarea con diferente dificultad.
        difficulty: 1 (fácil) a 5 (difícil)
        Fácil (1): 0.3 segundos, Difícil (5): 1.5 segundos
        """
        print(f"  Iniciando tarea {task_id} (dificultad: {difficulty})")
        
        # ⏱️ La dificultad determina el tiempo de procesamiento
        processing_time = difficulty * 0.3
        time.sleep(processing_time)
        
        result = task_id * difficulty
        print(f"  Tarea {task_id} completada - Resultado: {result}")
        return result
    
    def _worker_thread(self, task_id, difficulty):
        """Worker para procesamiento con hilos"""
        self.process_task(task_id, difficulty)
        
        # LOCK para evitar condiciones de carrera
        with self.thread_lock:
            self.tasks_completed_threads += 1
            print(f"  [THREAD] Tareas completadas: {self.tasks_completed_threads}")
    
    def _worker_process(self, task_id, difficulty):
        """Worker para procesamiento con procesos"""
        self.process_task(task_id, difficulty)
        
        # Incremento atómico usando memoria compartida
        with self.tasks_completed_processes.get_lock():
            self.tasks_completed_processes.value += 1
            print(f"  [PROCESS] Tareas completadas: {self.tasks_completed_processes.value}")
    
    def run_with_threads(self, tasks):
        """Ejecutar tareas usando hilos"""
        print("\n" + "="*60)
        print("EJECUTANDO CON HILOS (Threading)")
        print("="*60)
        
        self.tasks_completed_threads = 0
        threads = []
        start_time = time.time()
        
        for task_id, difficulty in tasks:
            t = threading.Thread(target=self._worker_thread, args=(task_id, difficulty))
            threads.append(t)
            t.start()
        
        for t in threads:
            t.join()
        
        elapsed = time.time() - start_time
        
        print(f"\n✓ Completadas: {self.tasks_completed_threads}/{len(tasks)} tareas")
        print(f"⏱ Tiempo total: {elapsed:.4f} segundos")
        print(f"📊 Promedio por tarea: {elapsed/len(tasks):.4f} segundos")
        
        return elapsed
    
    def run_with_processes(self, tasks):
        """Ejecutar tareas usando procesos"""
        print("\n" + "="*60)
        print("EJECUTANDO CON PROCESOS (Multiprocessing)")
        print("="*60)
        
        self.tasks_completed_processes.value = 0
        processes = []
        start_time = time.time()
        
        for task_id, difficulty in tasks:
            p = multiprocessing.Process(target=self._worker_process, args=(task_id, difficulty))
            processes.append(p)
            p.start()
        
        for p in processes:
            p.join()
        
        elapsed = time.time() - start_time
        
        print(f"\n✓ Completadas: {self.tasks_completed_processes.value}/{len(tasks)} tareas")
        print(f"⏱ Tiempo total: {elapsed:.4f} segundos")
        print(f"📊 Promedio por tarea: {elapsed/len(tasks):.4f} segundos")
        
        return elapsed


def generate_tasks(num_tasks=20):
    """Genera tareas aleatorias con dificultad 1–5"""
    return [(i, random.randint(1, 5)) for i in range(1, num_tasks + 1)]


def analyze_results(thread_time, process_time, num_tasks):
    """Analiza y compara los resultados"""
    print("\n" + "="*60)
    print("ANÁLISIS DE RESULTADOS")
    print("="*60)

    print(f"\n📈 Comparación de Rendimiento ({num_tasks} tareas):")
    print(f"  Hilos:    {thread_time:.4f} segundos")
    print(f"  Procesos: {process_time:.4f} segundos")
    
    difference = abs(thread_time - process_time)
    faster = "Hilos" if thread_time < process_time else "Procesos"
    percentage = (difference / max(thread_time, process_time)) * 100
    
    print(f"\n🏆 Ganador: {faster}")
    print(f"  Diferencia: {difference:.4f} segundos ({percentage:.2f}% más rápido)")
    
    print("\n📚 Análisis Teórico:")
    print("""
  HILOS (Threading):
    ✓ Comparten memoria del proceso principal
    ✓ Menor overhead de creación
    ✓ Ideales para tareas I/O-bound
    ✗ GIL limita paralelismo real
    
  PROCESOS (Multiprocessing):
    ✓ Paralelismo real en múltiples CPUs
    ✓ Ideales para CPU-bound
    ✗ Mayor overhead de creación
    
  PREVENCIÓN DE CONDICIONES DE CARRERA:
    • Hilos: threading.Lock()
    • Procesos: multiprocessing.Value() con get_lock()
    """)


def main():
    print("="*60)
    print("EXAMEN PRÁCTICO - SISTEMAS DISTRIBUIDOS")
    print("="*60)
    
    NUM_TASKS = 20
    print(f"\n🎲 Generando {NUM_TASKS} tareas...")
    
    tasks = generate_tasks(NUM_TASKS)
    print("\nPrimeras tareas generadas:")
    
    for task_id, difficulty in tasks[:5]:
        print(f"  Tarea {task_id}: dificultad {difficulty}")
    
    processor = TaskProcessor()
    
    thread_time = processor.run_with_threads(tasks)
    time.sleep(1)
    
    process_time = processor.run_with_processes(tasks)
    
    analyze_results(thread_time, process_time, NUM_TASKS)
    
    print("\n" + "="*60)
    print("✅ PARTE 1 COMPLETADA")
    print("="*60)


if __name__ == "__main__":
    multiprocessing.freeze_support()
    main()
