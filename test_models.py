import google.generativeai as genai
import os

# Ensure your key is exported in the terminal first!
genai.configure(api_key=os.environ.get("GEMINI_API_KEY"))

print("Querying Google AI Studio for available models...\n")

for m in genai.list_models():
    if 'generateContent' in m.supported_generation_methods:
        print(f"✅ Available: {m.name}")