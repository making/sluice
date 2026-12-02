package am.ik.sluice.llm.usage.dashboard.usage;

/**
 * The detail record's field an hourly list groups by. The OQL field is fixed here, never
 * taken from a request.
 */
public enum Dimension {

	ROUTE("route", "Route", "routes", "route"), MODEL("model", "Model", "models", "model"),
	CLIENT("client_id", "Client", "clients", "client");

	private final String field;

	private final String label;

	private final String path;

	private final String parameter;

	Dimension(String field, String label, String path, String parameter) {
		this.field = field;
		this.label = label;
		this.path = path;
		this.parameter = parameter;
	}

	public String field() {
		return this.field;
	}

	public String label() {
		return this.label;
	}

	public String path() {
		return this.path;
	}

	/** The query parameter its detail page takes (daily and hourly alike). */
	public String parameter() {
		return this.parameter;
	}

}
