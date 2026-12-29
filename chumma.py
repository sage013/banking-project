import requests

base_url = "https://pokeapi.co/api/v2/"

def get_pokemon_data(pokemon_name):
    url = f"{base_url}pokemon/{pokemon_name.lower()}"
  
    try:
        response = requests.get(url, timeout=10)
        response.raise_for_status()

        return response.json()

    except requests.exceptions.RequestException as e:
        print("Something went wrong:", e)
        return None




print(get_pokemon_data("pikachu"))


