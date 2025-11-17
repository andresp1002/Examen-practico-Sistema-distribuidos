from pymongo import MongoClient
from datetime import datetime
import hashlib


class DistributedStorage:
    def __init__(self, nodes=None):
        """
        Inicializa conexiones a múltiples nodos MongoDB
        """
        print("Conectando a nodos MongoDB...")

        # --------------------- Nodo 1 --------------------------------
        try:
            self.client1 = MongoClient(
                'mongodb://localhost:27017',
                serverSelectionTimeoutMS=5000
            )
            self.client1.admin.command('ping')
            self.db1 = self.client1['distributed_db']
            print("  - Nodo 1 conectado: mongodb://localhost:27017")
        except Exception as e:
            print(f"  - Error conectando a Nodo 1: {e}")
            self.db1 = None

        # --------------------- Nodo 2 --------------------------------
        try:
            self.client2 = MongoClient(
                'mongodb://localhost:27018',
                serverSelectionTimeoutMS=5000
            )
            self.client2.admin.command('ping')
            self.db2 = self.client2['distributed_db']
            print("  - Nodo 2 conectado: mongodb://localhost:27018")
        except Exception as e:
            print(f"  - Error conectando a Nodo 2: {e}")
            self.db2 = None

        if not self.db1 and not self.db2:
            raise ConnectionError("No se pudo conectar a ningún nodo MongoDB")

        nodes_active = sum([1 for db in [self.db1, self.db2] if db])
        print(f"\nSistema distribuido con {nodes_active} nodos activos\n")

    # ================================================================
    #       SELECCIÓN AUTOMÁTICA DE NODO
    # ================================================================
    def _select_node_for_document(self, document_data):
        document_id = str(document_data.get('id', document_data.get('document_id', 0)))
        hash_value = hashlib.md5(document_id.encode()).hexdigest()
        node_index = int(hash_value, 16) % 2

        if node_index == 0:
            return self.db1, "node1"
        else:
            return self.db2, "node2"

    # ================================================================
    #       INSERTAR DOCUMENTO
    # ================================================================
    def insert_document(self, data):
        target_db, node_name = self._select_node_for_document(data)

        if not target_db:
            print(f"  - Error: Nodo {node_name} no disponible")
            return None

        document = {
            '_id': data.get('id'),
            'data': data,
            'node': node_name,
            'created_at': datetime.now()
        }

        try:
            result = target_db.documents.insert_one(document)
            print(f"  - Documento {data.get('id')} guardado en {node_name}")
            return {
                'document_id': data.get('id'),
                'node': node_name,
                'inserted_id': str(result.inserted_id)
            }
        except Exception as e:
            print(f"  - Error insertando documento: {e}")
            return None

    # ================================================================
    #       BUSCAR DOCUMENTO EN TODOS LOS NODOS
    # ================================================================
    def find_document(self, document_id):
        print(f"\nBuscando documento {document_id}...")
        results = []

        if self.db1:
            doc1 = self.db1.documents.find_one({'_id': document_id})
            if doc1:
                doc1['source_node'] = 'node1'
                results.append(doc1)
                print("  - Encontrado en Nodo 1")

        if self.db2:
            doc2 = self.db2.documents.find_one({'_id': document_id})
            if doc2:
                doc2['source_node'] = 'node2'
                results.append(doc2)
                print("  - Encontrado en Nodo 2")

        if not results:
            print("  - Documento no encontrado")
            return None

        return results[0] if len(results) == 1 else results

    # ================================================================
    #       ESTADÍSTICAS
    # ================================================================
    def get_stats(self):
        print("\n" + "="*60)
        print("ESTADÍSTICAS DE DISTRIBUCIÓN")
        print("="*60)

        total_docs = 0
        node1_count = 0
        node2_count = 0

        if self.db1:
            node1_count = self.db1.documents.count_documents({})
            total_docs += node1_count

        if self.db2:
            node2_count = self.db2.documents.count_documents({})
            total_docs += node2_count

        node1_pct = (node1_count / total_docs * 100) if total_docs > 0 else 0
        node2_pct = (node2_count / total_docs * 100) if total_docs > 0 else 0

        print("\nNodo 1: mongodb://localhost:27017")
        print(f"  Nodo 1 tiene {node1_count} documentos ({node1_pct:.1f}%)")
        print(f"  {'▓' * int(node1_pct / 2)}")

        print("\nNodo 2: mongodb://localhost:27018")
        print(f"  Nodo 2 tiene {node2_count} documentos ({node2_pct:.1f}%)")
        print(f"  {'▓' * int(node2_pct / 2)}")

        print(f"\nTotal de documentos en el sistema: {total_docs}")
        print(f"Distribución: {node1_pct:.1f}% / {node2_pct:.1f}%")

        if total_docs > 0:
            balance_diff = abs(node1_count - node2_count)
            balance_score = 100 - (balance_diff / total_docs * 100)

            print(f"\nBalance de distribución: {balance_score:.1f}/100")
            if balance_score > 80:
                print("  Excelente distribución")
            elif balance_score > 60:
                print("  Distribución aceptable")
            else:
                print("  Distribución desbalanceada")

        return {
            'node1_count': node1_count,
            'node2_count': node2_count,
            'total': total_docs
        }

    # ================================================================
    #       LIMPIAR NODOS
    # ================================================================
    def clear_all(self):
        print("\nLimpiando todos los nodos...")

        deleted_total = 0

        if self.db1:
            result = self.db1.documents.delete_many({})
            print(f"  Nodo 1: {result.deleted_count} documentos eliminados")
            deleted_total += result.deleted_count

        if self.db2:
            result = self.db2.documents.delete_many({})
            print(f"  Nodo 2: {result.deleted_count} documentos eliminados")
            deleted_total += result.deleted_count

        print(f"  Total eliminados: {deleted_total}")

    # ================================================================
    #       CERRAR CONEXIONES
    # ================================================================
    def close(self):
        if hasattr(self, 'client1') and self.client1:
            self.client1.close()
        if hasattr(self, 'client2') and self.client2:
            self.client2.close()
        print("\nConexiones cerradas")


# ================================================================
#       GENERAR DOCUMENTOS DE EJEMPLO
# ================================================================
def generate_sample_data(num_documents=100):
    sample_data = []
    for i in range(num_documents):
        sample_data.append({
            'id': i,
            'name': f'Documento_{i}',
            'value': i * 10,
            'category': f'categoria_{i % 5}',
            'timestamp': datetime.now()
        })
    return sample_data


# ================================================================
#       MAIN DE PRUEBA
# ================================================================
def main():
    print("="*60)
    print("EXAMEN PRÁCTICO - SISTEMAS DISTRIBUIDOS")
    print("Parte 2: Almacenamiento Distribuido con MongoDB")
    print("="*60)

    try:
        print("\nTip: Asegúrate de que Docker esté ejecutándose:")
        print("   docker-compose up -d")
        print("   docker ps\n")

        storage = DistributedStorage()

        storage.clear_all()

        NUM_DOCS = 100
        print(f"\nGenerando e insertando {NUM_DOCS} documentos...")
        documents = generate_sample_data(NUM_DOCS)

        inserted_count = 0
        for doc in documents:
            result = storage.insert_document(doc)
            if result:
                inserted_count += 1

        print(f"\n{inserted_count}/{NUM_DOCS} documentos insertados exitosamente")

        storage.get_stats()

        print("\n" + "="*60)
        print("PRUEBA DE BÚSQUEDA DISTRIBUIDA")
        print("="*60)

        test_ids = [0, 50, 99]
        for doc_id in test_ids:
            result = storage.find_document(doc_id)
            if result:
                print(f"  Documento {doc_id}:")
                print(f"     Nombre: {result.get('data', {}).get('name')}")
                print(f"     Categoría: {result.get('data', {}).get('category')}")
                print(f"     Nodo: {result.get('source_node')}")

        print("\n" + "="*60)
        print("PARTE 2 COMPLETADA EXITOSAMENTE")
        print("="*60)

        storage.close()

    except Exception as e:
        print(f"\nError: {e}")
        print("\nSolución de problemas:")
        print("   1. Verifica que Docker esté corriendo: docker ps")
        print("   2. Inicia los contenedores: docker-compose up -d")
        print("   3. Espera unos segundos para que MongoDB inicie")


if __name__ == "__main__":
    main()
