import os
import io
import azure.functions as func
import datetime
import json
import logging
import requests
from dotenv import load_dotenv
import pandas as pd
from azure.storage.blob import BlobServiceClient
import random




app = func.FunctionApp()
load_dotenv()


logging.basicConfig( level=logging.INFO )
logger = logging.getLogger(__name__)

DOMAIN = os.getenv("DOMAIN")
AZURE_STORAGE_CONNECTION_STRING = os.getenv("AZURE_STORAGE_CONNECTION_STRING")
BLOB_CONTAINER_NAME = os.getenv("BLOB_CONTAINER_NAME")
STORA_ACCOUNT_NAME = os.getenv("STORA_ACCOUNT_NAME")


@app.queue_trigger(
    arg_name="azqueue",
    queue_name="requests",
    connection="QueueAzureWebJobsStorage"
) 
def QueueTriggerPokeReport(azqueue: func.QueueMessage):
    body = azqueue.get_body().decode('utf-8')
    record = json.loads(body)
    id = record[0]["id"]

    update_request( id , "inprogress" )
    logger.info("Estoy aqui")
    request_info = get_request(id)
    logger.info(" paso el request")
    # Numero de registros que se va extraer en el CSV 
    Sample_size_info = request_info[0]["sample_size"] 
    logger.info(" paso el Sample_size_info")
    pokemons = get_pokemons( request_info[0]["type"] )
    logger.info(" paso el pokemons")

    pokemons_info_sample =get_random_pokemons_(pokemons,Sample_size_info)
    logger.info(" paso el pokemons_info_sample")



    pokemons_extra_info=get_pokemons_full_info(pokemons_info_sample)

    pokemon_bytes = generate_csv_to_blob( pokemons_extra_info )
    blob_name = f"poke_report_{id}.csv"


    upload_csv_to_blob( blob_name=blob_name, csv_data=pokemon_bytes )
    logger.info( f"Archivo {blob_name} se subio con exito" )

    url_completa = f"https://{STORA_ACCOUNT_NAME}.blob.core.windows.net/{BLOB_CONTAINER_NAME}/{blob_name}"

    update_request( id , "completed",url_completa )



def update_request( id: int, status: str, url: str = None ) -> dict:
    payload = {
        "status": status
        , "id": id
    }
    if url:
        payload["url"] = url

    reponse = requests.put( f"{DOMAIN}/api/request" , json=payload )
    return reponse.json()

def get_request(id: int) -> dict:
    reponse = requests.get( f"{DOMAIN}/api/request/{id}"  )
    return reponse.json()

def get_pokemons( type: str ) -> dict:
    pokeapi_url = f"https://pokeapi.co/api/v2/type/{type}"
    response = requests.get(pokeapi_url, timeout=3000)
    data = response.json()
    pokemon_entries = data.get("pokemon", [] )
    return [ p["pokemon"] for p in pokemon_entries ]




def generate_csv_to_blob( pokemon_list: list ) -> bytes:
    df = pd.DataFrame( pokemon_list )
    output = io.StringIO()
    df.to_csv( output , index=False,sep=';',  encoding='utf-8' )
    csv_bytes = output.getvalue().encode('utf-8')
    output.close()
    return csv_bytes

def upload_csv_to_blob( blob_name: str, csv_data: bytes ):
    try:
        blob_service_client = BlobServiceClient.from_connection_string( AZURE_STORAGE_CONNECTION_STRING)
        blob_client = blob_service_client.get_blob_client( container = BLOB_CONTAINER_NAME, blob=blob_name )
        blob_client.upload_blob( csv_data , overwrite=True )
    except Exception as e:
        logger.error(f"Error al subir el archivo {e} ")
        raise  



# Nuevo metodo que obtiene informacion mas detallada de un pokemon
def get_pokemons_full_info( pokemon_list: list ) -> dict:
    pokemon_list_detail = []
    for  pokemon in pokemon_list:
        poke_name = pokemon['name']
        poke_url = pokemon['url'].strip()

        try:
            # Aqui se intentar obtener información completa del Pokémon
            response2 =requests.get(poke_url , timeout=3000)
            response2.raise_for_status()

            #--- STATS DE CADA POKEMON ----
            data2 = response2.json()
            pokemon_entries2 = data2.get("stats",[])
            stats_dict = { 
            p["stat"]["name"]: p["base_stat"] 
            for p in pokemon_entries2
            }


            # --- ABILITIES ---
            abilities = data2.get("abilities", [])
            abilities_list = [
                a["ability"]["name"]
                for a in abilities
            ]
            abilities_str = ", ".join(abilities_list)
        except Exception as e:
            # Si algo falla, ponemos valores seguros para evitar que truene el app
            stats_dict = {}
            abilities_str = None

        # Unir toda la información de cada Pokémon
        row_dict = {
            "name": poke_name,
            "url":poke_url,
            **stats_dict,
            "abilities": abilities_str
        }
        # Agregar cada pokemon en una lista nueva
        pokemon_list_detail.append(row_dict)

    
    return pokemon_list_detail


def get_random_pokemons_(pokemon_list: list, SampleSize: int) -> dict:
    # Número total de registros obtenidos de la lista
    total_registros = len(pokemon_list)

    # Si se especifica sample_size y es menor que el total, tomar muestra aleatoria
    if SampleSize is not None and SampleSize < total_registros:
        pokemons_randoms = random.sample(pokemon_list, SampleSize)
        return pokemons_randoms
    

    return pokemon_list