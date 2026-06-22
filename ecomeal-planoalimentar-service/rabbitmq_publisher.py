import pika
import json
from datetime import datetime

# Configurações de conexão
RABBITMQ_HOST = 'localhost'
CREDENTIALS = pika.PlainCredentials('ecomeal_admin', 'ecomeal_pass')

def publicar_evento(tipo_evento, plano_id, paciente_id):
    """
    Publica eventos de Plano Alimentar na fila do RabbitMQ.
    tipo_evento: 'PlanoAlimentarCriado' ou 'PlanoAlimentarAtualizado'
    """
    conexao = pika.BlockingConnection(pika.ConnectionParameters(RABBITMQ_HOST, credentials=CREDENTIALS))
    canal = conexao.channel()

    # Garante que a fila existe antes de enviar
    nome_fila = 'fila_recomendacoes'
    canal.queue_declare(queue=nome_fila, durable=True)

    # Monta o payload conforme a documentação de Implantação (Doc 06)
    mensagem = {
        "evento": tipo_evento,
        "planoId": plano_id,
        "pacienteId": paciente_id,
        # Define a chave correta dependendo do evento
        "dataCriacao" if tipo_evento == "PlanoAlimentarCriado" else "dataAtualizacao": datetime.now().isoformat()
    }

    # Publica a mensagem
    canal.basic_publish(
        exchange='',
        routing_key=nome_fila,
        body=json.dumps(mensagem),
        properties=pika.BasicProperties(
            delivery_mode=pika.spec.PERSISTENT_DELIVERY_MODE # Torna a mensagem persistente
        )
    )
    print(f" [x] Evento {tipo_evento} enviado com sucesso!")
    conexao.close()

# Exemplo de uso isolado:
# publicar_evento("PlanoAlimentarCriado", "uuid-plano-123", "uuid-paciente-456")