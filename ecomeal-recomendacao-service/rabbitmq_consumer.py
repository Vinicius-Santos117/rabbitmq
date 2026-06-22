import pika
import json
import requests

RABBITMQ_HOST = 'localhost'
CREDENTIALS = pika.PlainCredentials('ecomeal_admin', 'ecomeal_pass')

def callback(ch, method, properties, body):
    mensagem = json.loads(body)
    plano_id = mensagem['planoId']
    
    print(f" [x] Evento '{mensagem['evento']}' recebido!")
    print(f" [*] Buscando os detalhes completos do plano ID: {plano_id} via REST...")
    
    url_api = f"http://planoalimentar-service:8000/planos/{plano_id}"
    
    try:
        resposta = requests.get(url_api)
        
        if resposta.status_code == 200:
            dados_completos = resposta.json()
            print(" [V] Dados do plano obtidos com sucesso da API REST!")
            
            #  CODIGO GERAR MARMITA
            
        else:
            print(f" [!] Erro ao buscar plano. Status Code da API: {resposta.status_code}")
            
    except requests.exceptions.RequestException as e:
        print(f" [!] Falha de comunicação com a API REST: {e}")

    ch.basic_ack(delivery_tag=method.delivery_tag)

def iniciar_consumidor():
    conexao = pika.BlockingConnection(pika.ConnectionParameters(RABBITMQ_HOST, credentials=CREDENTIALS))
    canal = conexao.channel()

    nome_fila = 'fila_recomendacoes'
    canal.queue_declare(queue=nome_fila, durable=True)

    canal.basic_qos(prefetch_count=1)
    canal.basic_consume(queue=nome_fila, on_message_callback=callback)

    print(f" [*] Aguardando mensagens na fila '{nome_fila}'. Para sair pressione CTRL+C")
    try:
        canal.start_consuming()
    except KeyboardInterrupt:
        canal.stop_consuming()
        conexao.close()

if __name__ == "__main__":
    iniciar_consumidor()