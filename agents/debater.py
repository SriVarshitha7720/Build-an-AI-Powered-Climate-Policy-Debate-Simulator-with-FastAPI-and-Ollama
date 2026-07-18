import httpx
import logging
from typing import Dict, Any, List

logger = logging.getLogger(__name__)

class DebaterAgent:
    def __init__(self, country: str, base_url: str, model_name: str):
        self.country = country
        self.base_url = base_url.rstrip("/")
        self.model_name = model_name

    def generate_response(self, topic: str, history: List[Dict[str, Any]], policy_context: str) -> Dict[str, Any]:
        """Generates a debate response using Ollama and parses the content and stance."""
        # Formulate history context
        history_str = ""
        if history:
            for msg in history:
                history_str += f"Round {msg['round']} - {msg['agent']} (Stance: {msg['stance']}): {msg['message']}\n"
        else:
            history_str = "No debate history yet. You are the opening speaker."

        system_prompt = (
            f"You are the official debate representative for the {self.country}.\n"
            f"Your task is to participate in a structured debate on climate policy.\n"
            f"You must speak in a professional, diplomatic, yet firm tone representing your country's interests.\n\n"
            f"Your response MUST follow these rules:\n"
            f"1. It must be strictly based on your country's official policy points:\n{policy_context}\n\n"
            f"2. It must be a single cohesive paragraph discussing your country's position, responding if necessary to the debate history.\n"
            f"3. You MUST conclude your response by stating your stance on the debate topic.\n"
            f"4. The stance must be either 'supportive', 'opposed', or 'neutral' to the topic.\n"
            f"5. You MUST format the very last line of your output exactly as:\n"
            f"Stance: <stance_word>\n"
            f"(where <stance_word> is replaced by exactly one of: supportive, opposed, or neutral)"
        )

        user_content = (
            f"The debate topic is: '{topic}'\n\n"
            f"Here is the debate history so far:\n{history_str}\n\n"
            f"Please generate your single paragraph response and state your stance."
        )

        try:
            logger.info(f"Calling Ollama for {self.country} agent using model {self.model_name}...")
            
            # Using the chat endpoint of Ollama
            response = httpx.post(
                f"{self.base_url}/api/chat",
                json={
                    "model": self.model_name,
                    "messages": [
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": user_content}
                    ],
                    "options": {
                        "temperature": 0.3,
                        "top_p": 0.9
                    },
                    "stream": False
                },
                timeout=60.0
            )

            if response.status_code == 200:
                result_json = response.json()
                content = result_json["message"]["content"]
                logger.info(f"Ollama response received for {self.country}.")
            else:
                raise RuntimeError(f"Ollama returned status code {response.status_code}: {response.text}")

        except Exception as e:
            logger.error(f"Error generating debate response for {self.country}: {e}")
            # Fallback response in case Ollama fails
            content = self._get_fallback_content(topic)

        # Parse content and stance
        stance = self._parse_stance(content)
        message = self._clean_message(content)

        return {
            "agent": self.country,
            "message": message,
            "stance": stance
        }

    def _parse_stance(self, text: str) -> str:
        text_lower = text.lower().strip()
        lines = text_lower.split("\n")
        
        # Check last lines for "Stance:" key
        for line in reversed(lines):
            line = line.strip()
            if "stance:" in line:
                parts = line.split("stance:")
                if len(parts) > 1:
                    val = parts[1].strip().strip(".*`\"'")
                    for s in ["supportive", "opposed", "neutral"]:
                        if s in val:
                            return s

        # Scan last 200 chars for keywords if no explicit prefix line was found
        last_part = text_lower[-200:]
        found_stances = []
        for s in ["supportive", "opposed", "neutral"]:
            if s in last_part:
                found_stances.append(s)
        
        if len(found_stances) == 1:
            return found_stances[0]
        elif len(found_stances) > 1:
            # Get the one closest to the end
            return sorted(found_stances, key=lambda x: last_part.rfind(x))[-1]

        return "neutral"

    def _clean_message(self, text: str) -> str:
        text_stripped = text.strip()
        
        # Check if "stance:" is present in the text (case-insensitive)
        idx = text_stripped.lower().rfind("stance:")
        if idx != -1:
            # Slice up to "stance:"
            cleaned = text_stripped[:idx].strip()
            # Clean up trailing newlines, colons, dashes or asterisks
            return cleaned.rstrip(" \n\r\t-*:")
            
        # If "stance:" is not found, check if the last word is supportive/opposed/neutral
        # and remove it if it is at the very end
        text_lower = text_stripped.lower()
        for s in ["supportive", "opposed", "neutral"]:
            if text_lower.endswith(s):
                idx_s = text_lower.rfind(s)
                cleaned = text_stripped[:idx_s].strip()
                return cleaned.rstrip(" \n\r\t-*:")
                
        return text_stripped

    def _get_fallback_content(self, topic: str) -> str:
        # Build realistic default paragraph response and stance
        if self.country == "USA":
            return (
                f"As the representative of the United States, we are committed to addressing the global climate crisis "
                f"through technological innovation and robust investments in renewable energy. While we strongly support the goals "
                f"of the Paris Agreement, we maintain that commitments must be shared by all major economies. We cannot support "
                f"actions that place unilateral burdens on domestic trade. Stance: supportive"
            )
        elif self.country == "EU":
            return (
                f"The European Union stands firmly behind binding greenhouse gas reduction targets and believes that all nations "
                f"must take immediate responsibility for limiting global warming. We will continue to advocate for strong measures, "
                f"including carbon border adjustments like CBAM, to achieve complete climate neutrality by 2050. Stance: supportive"
            )
        else: # China
            return (
                f"China is committed to green development, aiming to peak carbon emissions before 2030 and achieve carbon neutrality "
                f"before 2060. However, we insist on the principle of common but differentiated responsibilities and oppose unilateral "
                f"trade barriers under the guise of climate policy. Stance: neutral"
            )
