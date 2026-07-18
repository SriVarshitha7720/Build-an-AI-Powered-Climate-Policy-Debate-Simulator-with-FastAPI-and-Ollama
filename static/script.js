console.log("EcoDebate JS: Script file loaded in browser.");

document.addEventListener("DOMContentLoaded", () => {
    console.log("EcoDebate JS: DOMContentLoaded event fired.");
    
    // DOM Elements
    const debateForm = document.getElementById("debate-form");
    const topicTextarea = document.getElementById("topic");
    const roundsSlider = document.getElementById("rounds");
    const roundsValue = document.getElementById("rounds-value");
    const startBtn = document.getElementById("start-btn");
    const btnText = document.getElementById("btn-text");
    const btnLoader = document.getElementById("btn-loader");
    
    const debateFeed = document.getElementById("debate-feed");
    const feedEmptyState = document.getElementById("feed-empty-state");
    const feedLoadingState = document.getElementById("feed-loading-state");
    const loadingStepText = document.getElementById("loading-step-text");
    const messageCount = document.getElementById("message-count");
    
    const suggestionTags = document.querySelectorAll(".suggestion-tag");
    const tabButtons = document.querySelectorAll(".tab-btn");
    const policyContentArea = document.getElementById("policy-content-area");

    // Live counter for slider
    roundsSlider.addEventListener("input", (e) => {
        const val = e.target.value;
        roundsValue.textContent = `${val} Round${val > 1 ? 's' : ''}`;
    });

    // Suggestions selector
    suggestionTags.forEach(tag => {
        tag.addEventListener("click", () => {
            topicTextarea.value = tag.getAttribute("data-topic");
            topicTextarea.focus();
        });
    });

    // Policy Tab System
    tabButtons.forEach(btn => {
        btn.addEventListener("click", async () => {
            const country = btn.getAttribute("data-country");
            console.log("EcoDebate JS: Policy tab clicked for country:", country);
            
            // Toggle active tabs
            tabButtons.forEach(b => b.classList.remove("active"));
            btn.classList.add("active");

            policyContentArea.classList.remove("empty");
            policyContentArea.innerHTML = `
                <div class="placeholder-text">
                    <i class="fa-solid fa-circle-notch fa-spin"></i>
                    <p>Fetching ${country.toUpperCase()} policies...</p>
                </div>
            `;

            try {
                const response = await fetch(`/policies/${country}`);
                if (!response.ok) {
                    throw new Error(`Failed to load: ${response.statusText}`);
                }
                const policyData = await response.json();
                renderPolicy(policyData);
            } catch (err) {
                policyContentArea.innerHTML = `
                    <div class="placeholder-text" style="color: #ef4444; opacity: 1;">
                        <i class="fa-solid fa-triangle-exclamation"></i>
                        <p>Error: ${err.message}</p>
                    </div>
                `;
            }
        });
    });

    function renderPolicy(data) {
        const countryClass = data.country.toLowerCase() + "-data";
        
        let keyPositionsHTML = data.key_positions.map(pos => `<li>${pos}</li>`).join("");
        let redLinesHTML = data.red_lines.map(red => `<li>${red}</li>`).join("");

        policyContentArea.innerHTML = `
            <div class="policy-data ${countryClass}">
                <h4>Key Positions:</h4>
                <ul>${keyPositionsHTML}</ul>
                <h4>Red Lines:</h4>
                <ul>${redLinesHTML}</ul>
            </div>
        `;
    }

    // Submit Debate Form
    debateForm.addEventListener("submit", async (e) => {
        e.preventDefault();

        const topic = topicTextarea.value.trim();
        const rounds = parseInt(roundsSlider.value);
        
        console.log("EcoDebate JS: Form submitted. Topic:", topic, "Rounds:", rounds);

        if (!topic) {
            console.warn("EcoDebate JS: Topic is empty, aborting.");
            return;
        }

        // Reset UI State for running simulation
        setLoadingState(true);
        clearDebateCards();

        // Simulate status updates in the loading skeleton text
        const statusPhrases = [
            "USA representative retrieving policy context from local RAG...",
            "USA agent is drafting arguments...",
            "EU representative indexing carbon directives...",
            "EU agent is formulating responses...",
            "China representative loading industrial transition data...",
            "China agent is negotiating stances...",
            "Synchronizing debate inputs across agents...",
            "Finalizing transcript sequence..."
        ];

        let statusIdx = 0;
        const statusInterval = setInterval(() => {
            if (statusIdx < statusPhrases.length) {
                loadingStepText.textContent = statusPhrases[statusIdx];
                statusIdx++;
            } else {
                statusIdx = 0;
            }
        }, 3000);

        try {
            console.log("EcoDebate JS: Sending POST /debate/start request...");
            const response = await fetch("/debate/start", {
                method: "POST",
                headers: {
                    "Content-Type": "application/json"
                },
                body: JSON.stringify({ topic, rounds })
            });

            clearInterval(statusInterval);

            if (!response.ok) {
                const errorData = await response.json().catch(() => ({}));
                console.error("EcoDebate JS: Server returned error response:", response.status, errorData);
                throw new Error(errorData.detail || `Server error: ${response.statusText}`);
            }

            const data = await response.json();
            console.log("EcoDebate JS: Debate simulation finished successfully. Data received:", data);
            
            // Hide loading skeleton
            feedLoadingState.classList.add("hidden");
            
            // Animate message insertion one by one for high quality simulation effect
            await displayTranscriptStaggered(data.messages);

        } catch (err) {
            clearInterval(statusInterval);
            feedLoadingState.classList.add("hidden");
            feedEmptyState.classList.remove("hidden");
            alert(`Simulation failed: ${err.message}`);
        } finally {
            setLoadingState(false);
        }
    });

    function setLoadingState(isLoading) {
        if (isLoading) {
            startBtn.disabled = true;
            btnText.textContent = "Simulating Debate...";
            btnLoader.classList.remove("hidden");
            feedEmptyState.classList.add("hidden");
            feedLoadingState.classList.remove("hidden");
            messageCount.classList.add("hidden");
        } else {
            startBtn.disabled = false;
            btnText.textContent = "Start Simulation";
            btnLoader.classList.add("hidden");
        }
    }

    function clearDebateCards() {
        // Clear all debate cards but keep loading/empty blocks in DOM
        const cards = debateFeed.querySelectorAll(".debate-card");
        cards.forEach(card => card.remove());
    }

    async function displayTranscriptStaggered(messages) {
        messageCount.classList.remove("hidden");
        messageCount.textContent = `0 / ${messages.length} Messages`;

        for (let i = 0; i < messages.length; i++) {
            const msgObj = messages[i];
            createDebateCard(msgObj);
            
            messageCount.textContent = `${i + 1} / ${messages.length} Messages`;
            
            // Scroll to bottom of debate feed
            debateFeed.scrollTo({
                top: debateFeed.scrollHeight,
                behavior: 'smooth'
            });

            // Add slight wait between turns to feel like a real dialogue stream
            if (i < messages.length - 1) {
                await new Promise(resolve => setTimeout(resolve, 800));
            }
        }
    }

    function createDebateCard(msg) {
        const card = document.createElement("div");
        card.className = "debate-card";

        const countryCode = msg.agent.toLowerCase();
        const dateStr = new Date(msg.timestamp).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });

        let flagIcon = '<i class="fa-solid fa-flag"></i>';
        if (countryCode === 'usa') {
            flagIcon = '<i class="fa-solid fa-flag-usa"></i>';
        }

        card.innerHTML = `
            <div class="card-header">
                <div class="agent-badge ${countryCode}">
                    ${flagIcon} ${msg.agent}
                </div>
                <div class="meta-badges">
                    <span class="round-badge">Round ${msg.round}</span>
                    <span class="stance-badge ${msg.stance}">${msg.stance}</span>
                </div>
            </div>
            <div class="card-body">
                <p>${msg.message}</p>
            </div>
            <div class="card-footer">
                <span>${dateStr} UTC</span>
            </div>
        `;

        // Prepend before loader or append
        debateFeed.appendChild(card);
    }
});
